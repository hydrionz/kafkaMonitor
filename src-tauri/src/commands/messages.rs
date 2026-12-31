//! 消息查看命令（02 §7.3 #22–#27；MSG-01~10）。

use std::io::{BufWriter, Write};
use std::sync::Arc;

use km_core::constants::{DETAIL_RENDER_LIMIT_MAX, EXPORT_MAX_RECORDS};
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    ExportFormat, ExportRequest, ExportResult, FetchRequest, FetchResult, FieldRef, FilterRequest,
    FilterResult, JobPhase, RenderRequest, RenderedField, SaveRequest, SaveResult, SortRequest,
    SortResult,
};
use km_core::rules::content_type::filter_text;
use km_core::rules::filter::{CompiledFilter, RecordFilterInput};
use km_core::rules::validate::{validate_fetch_request, validate_job_id};
use tauri::{AppHandle, State};

use crate::commands::join_err;
use crate::events;
use crate::state::{AppState, Dataset};

fn dataset(state: &AppState, id: &str) -> KmResult<Arc<Dataset>> {
    state
        .datasets
        .get(id)
        .map(|r| r.value().clone())
        .ok_or_else(|| {
            KmError::invalid_input("数据集已释放，请重新拉取消息").hint("点击「拉取」重新加载")
        })
}

fn field_bytes(ds: &Dataset, index: usize, field: &FieldRef) -> KmResult<Option<Vec<u8>>> {
    let rec = ds
        .records
        .get(index)
        .ok_or_else(|| KmError::invalid_input("消息索引无效").field("index"))?;
    match field {
        FieldRef::Key => Ok(rec.key.clone()),
        FieldRef::Value => Ok(rec.value.clone()),
        FieldRef::Header { index: hi } => match rec.header(*hi) {
            Some(v) => Ok(v.map(|b| b.to_vec())),
            None => Err(
                KmError::invalid_input(format!("Header 索引 {hi} 无效")).field("field")
            ),
        },
    }
}

fn file_io_err(path: &str, e: &std::io::Error) -> KmError {
    KmError::new(ErrorCode::FileIo, format!("保存文件失败：{path}"))
        .hint("请检查路径是否存在、目录是否可写")
        .raw(e.to_string())
}

#[tauri::command]
pub async fn messages_fetch(
    app: AppHandle,
    state: State<'_, AppState>,
    req: FetchRequest,
) -> KmResult<FetchResult> {
    validate_fetch_request(&req)?;
    let session = state.session(&req.connection_id)?;
    let token = state.jobs.try_insert_fetch(&req.job_id, &req.connection_id)?;

    let topic = req.topic.clone();
    let partition = req.partition;
    let start = req.start.clone();
    let max_per_partition = req.max_per_partition;
    let connection_id = req.connection_id.clone();
    let job_id = req.job_id.clone();

    let app_cb = app.clone();
    let job_cb = job_id.clone();
    let progress = move |done: u64, total: u64| {
        events::emit_job_progress(&app_cb, &job_cb, JobPhase::Fetch, done, total);
    };
    let s = session.clone();
    let cancel = token.clone();
    let topic_for_task = topic.clone();
    let outcome = tokio::task::spawn_blocking(move || {
        km_kafka::fetch::fetch_messages(
            &s,
            &topic_for_task,
            partition,
            start,
            max_per_partition,
            &cancel,
            progress,
        )
    })
    .await
    .map_err(join_err);
    state.jobs.finish_fetch(&job_id);
    let outcome = match outcome {
        Ok(Ok(o)) => o,
        Ok(Err(e)) => {
            state.note_err(&app, &connection_id, &e);
            return Err(e);
        }
        Err(e) => return Err(e),
    };
    state.note_ok(&app, &connection_id);
    let dataset_id = state.next_dataset_id();
    let memory_budget_hit = outcome.memory_budget_hit;
    let ds = Arc::new(Dataset {
        id: dataset_id.clone(),
        connection_id,
        topic,
        partition,
        records: outcome.stored,
        memory_budget_hit,
    });
    state.datasets.insert(dataset_id.clone(), ds);
    Ok(FetchResult {
        dataset_id,
        rows: outcome.rows,
        requested_per_partition: max_per_partition,
        memory_budget_hit,
        notices: outcome.notices,
    })
}

#[tauri::command]
pub fn messages_cancel(state: State<'_, AppState>, job_id: String) -> KmResult<()> {
    validate_job_id(&job_id)?;
    state.jobs.cancel_fetch(&job_id);
    Ok(())
}

#[tauri::command]
pub fn dataset_release(state: State<'_, AppState>, dataset_id: String) -> KmResult<()> {
    if dataset_id.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 dataset_id").field("dataset_id"));
    }
    if let Some((_, ds)) = state.datasets.remove(&dataset_id) {
        tracing::debug!(dataset_id = %ds.id, topic = %ds.topic, partition = ?ds.partition, "释放数据集");
    }
    Ok(())
}

#[tauri::command]
pub async fn message_render(
    state: State<'_, AppState>,
    req: RenderRequest,
) -> KmResult<RenderedField> {
    let ds = dataset(&state, &req.dataset_id)?;
    let bytes = field_bytes(&ds, req.index, &req.field)?;
    let settings = state.settings_snapshot();
    let limit = match req.limit_bytes {
        Some(l) => {
            if l == 0 || l > DETAIL_RENDER_LIMIT_MAX {
                return Err(KmError::invalid_input(format!(
                    "显示上限超出范围（1 B–{} MiB）",
                    DETAIL_RENDER_LIMIT_MAX / (1024 * 1024)
                ))
                .field("limit_bytes"));
            }
            l
        }
        None => settings.detail_render_limit_bytes,
    };
    let format = req.format;
    tokio::task::spawn_blocking(move || {
        km_codec::render::render_field(bytes.as_deref(), format, limit)
    })
    .await
    .map_err(join_err)
}

#[tauri::command]
pub async fn messages_filter(
    state: State<'_, AppState>,
    req: FilterRequest,
) -> KmResult<FilterResult> {
    let ds = dataset(&state, &req.dataset_id)?;
    let filter = CompiledFilter::compile(&req.criteria)?;
    tokio::task::spawn_blocking(move || {
        if filter.is_trivial() {
            let count = ds.records.len();
            return FilterResult {
                matched_indices: (0..count).collect(),
                count,
            };
        }
        let mut matched = Vec::new();
        for (i, rec) in ds.records.iter().enumerate() {
            let input = RecordFilterInput {
                offset: rec.offset.to_string(),
                key_auto: rec.key.as_deref().map(filter_text),
                value_auto: rec.value.as_deref().map(filter_text),
                header_keys: rec.headers.iter().map(|h| h.key.clone()).collect(),
                header_values: rec
                    .headers
                    .iter()
                    .map(|h| h.value.as_deref().map(filter_text))
                    .collect(),
            };
            if filter.matches(&input) {
                matched.push(i);
            }
        }
        let count = matched.len();
        FilterResult {
            matched_indices: matched,
            count,
        }
    })
    .await
    .map_err(join_err)
}

#[tauri::command]
pub async fn message_save(state: State<'_, AppState>, req: SaveRequest) -> KmResult<SaveResult> {
    let ds = dataset(&state, &req.dataset_id)?;
    let bytes = field_bytes(&ds, req.index, &req.field)?.ok_or_else(|| {
        KmError::new(
            ErrorCode::FormatError,
            "该字段为 null，没有可保存的原始字节",
        )
        .hint("请选择 Key / Value 非 null 的消息")
    })?;
    let path = req.path.trim().to_string();
    if path.is_empty() {
        return Err(KmError::invalid_input("保存路径不能为空")
            .field("path")
            .hint("请通过系统保存对话框选择路径"));
    }
    if !std::path::Path::new(&path).is_absolute() {
        return Err(KmError::invalid_input("保存路径必须为绝对路径")
            .field("path")
            .hint("请通过系统保存对话框选择路径"));
    }
    let path_for_task = path.clone();
    let bytes_written = tokio::task::spawn_blocking(move || -> KmResult<u64> {
        use std::io::Write;
        let mut f = std::fs::File::create(&path_for_task)
            .map_err(|e| file_io_err(&path_for_task, &e))?;
        for chunk in bytes.chunks(64 * 1024) {
            f.write_all(chunk).map_err(|e| file_io_err(&path_for_task, &e))?;
        }
        f.flush().map_err(|e| file_io_err(&path_for_task, &e))?;
        Ok(bytes.len() as u64)
    })
    .await
    .map_err(join_err)??;
    Ok(SaveResult {
        bytes_written,
        path,
    })
}

// ---------------------------------------------------------------------------
// OPT-03 表头排序（messages_sort，#33）与 OPT-04 多选导出（messages_export，#32）
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn messages_sort(state: State<'_, AppState>, req: SortRequest) -> KmResult<SortResult> {
    let ds = dataset(&state, &req.dataset_id)?;
    let len = ds.records.len() as u32;
    for &i in &req.indices {
        if i >= len {
            return Err(
                KmError::invalid_input(format!("索引 {i} 越界（当前数据集共 {len} 条）"))
                    .field("indices")
                    .hint("请重新拉取消息后再排序"),
            );
        }
    }
    let column = req.column;
    let desc = req.desc;
    let indices = req.indices.clone();
    let out = tokio::task::spawn_blocking(move || {
        km_core::rules::sort::sort_indices(&ds.records, &indices, column, desc)
    })
    .await
    .map_err(join_err)?;
    let count = out.len() as u32;
    Ok(SortResult { indices: out, count })
}

struct CountingWriter<W: std::io::Write> {
    inner: W,
    written: u64,
}

impl<W: std::io::Write> std::io::Write for CountingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn export_file_io(path: &str, detail: &str) -> KmError {
    KmError::new(ErrorCode::FileIo, format!("导出文件失败：{path}"))
        .hint("请检查目标路径是否为绝对路径、目录是否存在且可写")
        .raw(detail)
}

fn write_export_inner(
    ds: &Dataset,
    indices: &[u32],
    format: ExportFormat,
    tmp_path: &str,
    target_path: &str,
) -> std::io::Result<u64> {
    use km_core::rules::export as export;
    let file = std::fs::File::create(tmp_path)?;
    let mut w = CountingWriter {
        inner: BufWriter::with_capacity(64 * 1024, file),
        written: 0,
    };
    match format {
        ExportFormat::RawBundle => {
            export::write_kmb1_header(&mut w, indices.len() as u32)?;
            for &idx in indices {
                export::write_kmb1_record(&mut w, &ds.records[idx as usize])?;
            }
        }
        ExportFormat::Csv => {
            export::write_csv_header(&mut w)?;
            for &idx in indices {
                export::write_csv_record(&mut w, &ds.records[idx as usize])?;
            }
        }
        ExportFormat::Json => {
            w.write_all(b"[")?;
            for (n, &idx) in indices.iter().enumerate() {
                if n > 0 {
                    w.write_all(b",")?;
                }
                export::write_json_record(&mut w, &ds.records[idx as usize])?;
            }
            w.write_all(b"]")?;
        }
    }
    let CountingWriter { inner, written } = w;
    let file = inner.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(tmp_path, target_path)?;
    Ok(written)
}

fn write_export_file(
    ds: &Dataset,
    indices: &[u32],
    format: ExportFormat,
    path: &str,
) -> KmResult<u64> {
    let tmp_path = format!("{path}.tmp");
    match write_export_inner(ds, indices, format, &tmp_path, path) {
        Ok(bytes) => Ok(bytes),
        Err(e) => {
            let _ = std::fs::remove_file(&tmp_path);
            Err(export_file_io(path, &e.to_string()))
        }
    }
}

#[tauri::command]
pub async fn messages_export(
    state: State<'_, AppState>,
    req: ExportRequest,
) -> KmResult<ExportResult> {
    let ds = dataset(&state, &req.dataset_id)?;
    if req.indices.is_empty() {
        return Err(
            KmError::invalid_input("请选择要导出的消息（未提供任何索引）")
                .field("indices")
                .hint("请勾选消息，或选择导出全部命中结果"),
        );
    }
    let len = ds.records.len() as u32;
    for &i in &req.indices {
        if i >= len {
            return Err(
                KmError::invalid_input(format!("索引 {i} 越界（当前数据集共 {len} 条）"))
                    .field("indices")
                    .hint("请重新拉取消息后再导出"),
            );
        }
    }
    let mut indices: Vec<u32> = req.indices.clone();
    indices.sort_unstable();
    indices.dedup();
    if indices.len() as u64 > u64::from(EXPORT_MAX_RECORDS) {
        return Err(
            KmError::invalid_input(format!(
                "单次导出最多 {EXPORT_MAX_RECORDS} 条记录（当前 {} 条）",
                indices.len()
            ))
            .field("indices")
            .hint("请减少选中条数后分批导出"),
        );
    }
    let path = req.path.trim().to_string();
    let p = std::path::Path::new(&path);
    if path.is_empty() || !p.is_absolute() {
        return Err(export_file_io(&path, "导出路径必须为绝对路径"));
    }
    match p.parent() {
        Some(parent) if parent.is_dir() => {}
        _ => return Err(export_file_io(&path, "导出目录不存在或不可用")),
    }
    let format = req.format;
    let dataset_truncated = ds.memory_budget_hit;
    let record_count = indices.len() as u32;
    let ds_for_task = ds.clone();
    let path_for_task = path.clone();
    let bytes_written = tokio::task::spawn_blocking(move || {
        write_export_file(&ds_for_task, &indices, format, &path_for_task)
    })
    .await
    .map_err(join_err)??;
    Ok(ExportResult {
        record_count,
        bytes_written,
        path,
        dataset_truncated,
    })
}
