//! 消息发送命令（02 §7.3 #28–#31；SEND-01、03~07）。

use km_core::constants::{ADMIN_OP_TIMEOUT, SEND_FILE_MAX_BYTES, TEXT_FILE_MAX_BYTES};
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    BatchFailure, BatchSendRequest, BatchSendResult, BinaryFormat, BinaryInput,
    FileLoadTextRequest, JobPhase, JobRef, LoadedFile, LoadedTextFile, SendFileField,
    SendFileLoadRequest, SendResult, SingleSendRequest,
};
use km_core::rules::validate::{
    validate_batch_request, validate_file_load_text_request, validate_job_id,
    validate_single_send_request,
};
use km_kafka::admin;
use km_kafka::produce::{BatchLineInput, PreparedHeader, PreparedRecord};
use tauri::{AppHandle, State};

use crate::commands::join_err;
use crate::events;
use crate::jobs::{BatchFailedLine, BatchJobContext};
use crate::state::{is_connection_class, AppState};

fn line_error(mut err: KmError, line_no: u32) -> KmError {
    if err.line_no.is_none() {
        err.line_no = Some(line_no);
    }
    err
}

#[tauri::command]
pub async fn message_send(
    app: AppHandle,
    state: State<'_, AppState>,
    req: SingleSendRequest,
) -> KmResult<SendResult> {
    validate_single_send_request(&req)?;
    let session = state.session(&req.connection_id)?;

    // 发送前解析与校验（EX-14：失败不向 Kafka 发送任何消息）；key/value 支持文件句柄来源（OPT-06）
    let key = resolve_send_input(&req.key, "key", "Key", &req.job_id, &state)?;
    let value = resolve_send_input(&req.value, "value", "Value", &req.job_id, &state)?;
    let mut headers: Vec<PreparedHeader> = Vec::with_capacity(req.headers.len());
    for (i, h) in req.headers.iter().enumerate() {
        let label = format!("Header #{}", i + 1);
        if h.key.trim().is_empty() {
            return Err(
                KmError::new(ErrorCode::FormatError, format!("{label}：Key 不能为空"))
                    .field(format!("header{i}"))
                    .hint("请修正后重试；校验失败不会向 Kafka 发送任何消息"),
            );
        }
        let field = format!("header{i}");
        let v = km_codec::parse::parse_binary_input(&h.value, &field, &format!("{label} 值"))?;
        headers.push(PreparedHeader {
            key: h.key.clone(),
            value: v,
        });
    }

    // Topic / 分区校验（metadata）
    {
        let s = session.clone();
        let topic = req.topic.clone();
        let partition = req.partition;
        let check = tokio::task::spawn_blocking(move || {
            admin::validate_topic_partition(&s, &topic, partition, ADMIN_OP_TIMEOUT)
        })
        .await
        .map_err(join_err)?;
        if let Err(e) = check {
            state.note_err(&app, &req.connection_id, &e);
            return Err(e);
        }
    }

    let rec = PreparedRecord {
        key,
        value,
        headers,
    };
    let res = km_kafka::produce::send_single(&session, &req.topic, req.partition, rec).await?;
    match &res.error {
        Some(err) if is_connection_class(err) => {
            state.note_err(&app, &req.connection_id, err);
        }
        None => state.note_ok(&app, &req.connection_id),
        _ => {}
    }
    Ok(res)
}

#[tauri::command]
pub async fn message_send_batch(
    app: AppHandle,
    state: State<'_, AppState>,
    req: BatchSendRequest,
) -> KmResult<BatchSendResult> {
    validate_batch_request(&req)?;
    // 行级解析校验（任一失败整体不发送；错误带 line_no / field）
    let parsed = km_core::rules::batch_parse::parse_batch_lines(
        req.mode,
        &req.delimiter,
        req.key_format,
        req.value_format,
        &req.lines,
    )?;
    let session = state.session(&req.connection_id)?;

    // Topic / 分区校验
    {
        let s = session.clone();
        let topic = req.topic.clone();
        let partition = req.partition;
        let check = tokio::task::spawn_blocking(move || {
            admin::validate_topic_partition(&s, &topic, partition, ADMIN_OP_TIMEOUT)
        })
        .await
        .map_err(join_err)?;
        if let Err(e) = check {
            state.note_err(&app, &req.connection_id, &e);
            return Err(e);
        }
    }

    let total = parsed.len() as u32;
    state.jobs.try_insert_batch(
        &req.job_id,
        BatchJobContext {
            connection_id: req.connection_id.clone(),
            topic: req.topic.clone(),
            partition: req.partition,
            total,
            failed: Vec::new(),
        },
    )?;

    let inputs: Vec<BatchLineInput> = parsed
        .iter()
        .map(|l| BatchLineInput {
            line_no: l.line_no,
            key: l.key.clone(),
            value: l.value.clone(),
        })
        .collect();
    let app_cb = app.clone();
    let job_cb = req.job_id.clone();
    let progress = move |done: u64, total: u64| {
        events::emit_job_progress(&app_cb, &job_cb, JobPhase::Send, done, total);
    };
    let outcomes =
        km_kafka::produce::send_batch_lines(&session, &req.topic, req.partition, &inputs, progress)
            .await;

    let mut failed: Vec<BatchFailedLine> = Vec::new();
    for (i, o) in outcomes.into_iter().enumerate() {
        if let Err(err) = o.result {
            failed.push(BatchFailedLine {
                line_no: o.line_no,
                key: parsed[i].key.clone(),
                value: parsed[i].value.clone(),
                error: line_error(err, o.line_no),
            });
        }
    }
    state.jobs.update_batch_failed(&req.job_id, failed.clone());
    if let Some(first) = failed.iter().find(|f| is_connection_class(&f.error)) {
        state.note_err(&app, &req.connection_id, &first.error);
    } else if failed.len() < parsed.len() {
        state.note_ok(&app, &req.connection_id);
    }
    let failures: Vec<BatchFailure> = failed
        .iter()
        .map(|f| BatchFailure {
            line_no: f.line_no,
            error: f.error.clone(),
        })
        .collect();
    Ok(BatchSendResult {
        job_id: req.job_id.clone(),
        total,
        succeeded: total.saturating_sub(failures.len() as u32),
        failed: failures,
    })
}

#[tauri::command]
pub async fn batch_retry(
    app: AppHandle,
    state: State<'_, AppState>,
    req: JobRef,
) -> KmResult<BatchSendResult> {
    validate_job_id(&req.job_id)?;
    let snap = state.jobs.batch_snapshot(&req.job_id)?;
    let session = state.session(&snap.connection_id)?;
    if snap.failed.is_empty() {
        return Ok(BatchSendResult {
            job_id: req.job_id,
            total: snap.total,
            succeeded: snap.total,
            failed: Vec::new(),
        });
    }
    let inputs: Vec<BatchLineInput> = snap
        .failed
        .iter()
        .map(|f| BatchLineInput {
            line_no: f.line_no,
            key: f.key.clone(),
            value: f.value.clone(),
        })
        .collect();
    let app_cb = app.clone();
    let job_cb = req.job_id.clone();
    let progress = move |done: u64, total: u64| {
        events::emit_job_progress(&app_cb, &job_cb, JobPhase::Send, done, total);
    };
    let outcomes = km_kafka::produce::send_batch_lines(
        &session,
        &snap.topic,
        snap.partition,
        &inputs,
        progress,
    )
    .await;

    let mut remaining: Vec<BatchFailedLine> = Vec::new();
    for (i, o) in outcomes.into_iter().enumerate() {
        if let Err(err) = o.result {
            remaining.push(BatchFailedLine {
                line_no: o.line_no,
                key: snap.failed[i].key.clone(),
                value: snap.failed[i].value.clone(),
                error: line_error(err, o.line_no),
            });
        }
    }
    state
        .jobs
        .update_batch_failed(&req.job_id, remaining.clone());
    if let Some(first) = remaining.iter().find(|f| is_connection_class(&f.error)) {
        state.note_err(&app, &snap.connection_id, &first.error);
    } else if remaining.len() < snap.failed.len() {
        state.note_ok(&app, &snap.connection_id);
    }
    let failures: Vec<BatchFailure> = remaining
        .iter()
        .map(|f| BatchFailure {
            line_no: f.line_no,
            error: f.error.clone(),
        })
        .collect();
    Ok(BatchSendResult {
        job_id: req.job_id,
        total: snap.total,
        succeeded: snap.total.saturating_sub(failures.len() as u32),
        failed: failures,
    })
}

#[tauri::command]
pub fn job_close(state: State<'_, AppState>, req: JobRef) -> KmResult<()> {
    validate_job_id(&req.job_id)?;
    state.jobs.close(&req.job_id);
    Ok(())
}

/// 解析单条发送 Key/Value：isNull 优先；format=file 时从该 job_id 的暂存表取字节（OPT-06）。
fn resolve_send_input(
    input: &BinaryInput,
    field: &str,
    label: &str,
    job_id: &str,
    state: &AppState,
) -> KmResult<Option<Vec<u8>>> {
    if input.is_null {
        return Ok(None);
    }
    if input.format == BinaryFormat::File {
        let file_id = input
            .file_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                KmError::invalid_input("文件已失效，请重新选择")
                    .field(field)
                    .hint("请重新选择文件后再发送")
            })?;
        let bytes = state.jobs.get_staged(job_id, file_id).ok_or_else(|| {
            KmError::invalid_input("文件已失效，请重新选择")
                .field(field)
                .hint("文件句柄无效、已释放或不属于当前任务，请重新选择文件")
        })?;
        return Ok(Some(bytes));
    }
    km_codec::parse::parse_binary_input(input, field, label)
}

fn file_too_large_err(path: &str, size: u64) -> KmError {
    KmError::new(
        ErrorCode::FileTooLarge,
        format!(
            "文件过大（{size} 字节），超过上限 {} MiB",
            SEND_FILE_MAX_BYTES / (1024 * 1024)
        ),
    )
    .field("path")
    .hint("请更换较小的文件，或拆分内容后分批发送")
    .raw(format!("{path}: {size} bytes"))
}

/// OPT-06 文件加载发送（#34）：读取本地文件一次并暂存到该 job_id 名下（内存），返回 fileId 句柄与 2 KiB 预览。
#[tauri::command]
pub async fn send_file_load(
    state: State<'_, AppState>,
    req: SendFileLoadRequest,
) -> KmResult<LoadedFile> {
    validate_job_id(&req.job_id)?;
    let path = req.path.trim().to_string();
    let p = std::path::PathBuf::from(&path);
    if path.is_empty() || !p.is_absolute() {
        return Err(KmError::invalid_input("文件路径必须为绝对路径")
            .field("path")
            .hint("请通过「选择文件」对话框或拖拽选择本地文件"));
    }
    let field_name = match req.field {
        SendFileField::Key => "key",
        SendFileField::Value => "value",
    };
    let path_for_task = path.clone();
    let bytes = tokio::task::spawn_blocking(move || -> KmResult<Vec<u8>> {
        let meta = std::fs::metadata(&path_for_task).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                KmError::new(ErrorCode::FileIo, format!("文件不存在：{path_for_task}"))
                    .field("path")
                    .hint("请确认文件路径后重试")
            }
            _ => KmError::new(ErrorCode::FileIo, format!("无法读取文件：{path_for_task}"))
                .field("path")
                .hint("请检查文件读取权限后重试")
                .raw(e.to_string()),
        })?;
        if !meta.is_file() {
            return Err(KmError::invalid_input("请选择普通文件（不支持目录等）")
                .field("path")
                .hint("请选择一个本地文件")
                .raw(path_for_task.clone()));
        }
        if meta.len() > SEND_FILE_MAX_BYTES {
            return Err(file_too_large_err(&path_for_task, meta.len()));
        }
        let data = std::fs::read(&path_for_task).map_err(|e| {
            KmError::new(ErrorCode::FileIo, format!("无法读取文件：{path_for_task}"))
                .field("path")
                .hint("请检查文件读取权限后重试")
                .raw(e.to_string())
        })?;
        if data.len() as u64 > SEND_FILE_MAX_BYTES {
            return Err(file_too_large_err(&path_for_task, data.len() as u64));
        }
        Ok(data)
    })
    .await
    .map_err(join_err)??;
    let size_bytes = bytes.len() as u64;
    let preview = km_core::rules::content_type::preview_field(Some(&bytes));
    let file_id = state.jobs.stage_file(&req.job_id, field_name, bytes);
    Ok(LoadedFile {
        file_id,
        path,
        size_bytes,
        preview,
    })
}

fn text_file_too_large_err(path: &str, size: u64) -> KmError {
    KmError::new(
        ErrorCode::FileTooLarge,
        format!(
            "文件过大（{size} 字节），超过上限 {} MiB",
            TEXT_FILE_MAX_BYTES / (1024 * 1024)
        ),
    )
    .field("path")
    .hint("文件过大，请分批发送或拆分文件")
    .raw(format!("{path}: {size} bytes"))
}

/// v1.3 增补⑤（#35 file_load_text，OPT-01 批量发送导入文本文件）：
/// 同步命令、无暂存状态、幂等；剥离 BOM 并把 CRLF/CR 规范化为 LF，sizeBytes 为原文件字节数。
#[tauri::command]
pub async fn file_load_text(req: FileLoadTextRequest) -> KmResult<LoadedTextFile> {
    validate_file_load_text_request(&req)?;
    let path = req.path.trim().to_string();
    let path_for_task = path.clone();
    let (size_bytes, text) = tokio::task::spawn_blocking(move || -> KmResult<(u64, String)> {
        let meta = std::fs::metadata(&path_for_task).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                KmError::new(ErrorCode::FileIo, format!("文件不存在：{path_for_task}"))
                    .field("path")
                    .hint("请检查路径是否存在、可读")
            }
            _ => KmError::new(ErrorCode::FileIo, format!("无法读取文件：{path_for_task}"))
                .field("path")
                .hint("请检查路径是否存在、可读")
                .raw(e.to_string()),
        })?;
        if !meta.is_file() {
            return Err(KmError::invalid_input("请选择普通文件（不支持目录等）")
                .field("path")
                .hint("请选择一个本地文本文件")
                .raw(path_for_task.clone()));
        }
        if meta.len() > TEXT_FILE_MAX_BYTES {
            return Err(text_file_too_large_err(&path_for_task, meta.len()));
        }
        let bytes = std::fs::read(&path_for_task).map_err(|e| {
            KmError::new(ErrorCode::FileIo, format!("无法读取文件：{path_for_task}"))
                .field("path")
                .hint("请检查路径是否存在、可读")
                .raw(e.to_string())
        })?;
        if bytes.len() as u64 > TEXT_FILE_MAX_BYTES {
            return Err(text_file_too_large_err(&path_for_task, bytes.len() as u64));
        }
        let size_bytes = bytes.len() as u64;
        let text =
            km_core::rules::content_type::normalize_text_file_bytes(&bytes).ok_or_else(|| {
                KmError::new(ErrorCode::FormatError, "文件内容不是合法的 UTF-8 文本")
                    .field("path")
                    .hint("请选择 UTF-8 编码的文本文件")
                    .raw(path_for_task.clone())
            })?;
        Ok((size_bytes, text))
    })
    .await
    .map_err(join_err)??;
    Ok(LoadedTextFile {
        path,
        size_bytes,
        text,
    })
}
