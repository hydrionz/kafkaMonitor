//! 消息查看命令（02 §7.3 #22–#27；MSG-01~10）。

use std::sync::Arc;

use km_core::constants::DETAIL_RENDER_LIMIT_MAX;
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    FetchRequest, FetchResult, FieldRef, FilterRequest, FilterResult, JobPhase, RenderRequest,
    RenderedField, SaveRequest, SaveResult,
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
        .hint("请检查路径是否存在、目录是否可写（EX-25）")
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
    let ds = Arc::new(Dataset {
        id: dataset_id.clone(),
        connection_id,
        topic,
        partition,
        records: outcome.stored,
    });
    state.datasets.insert(dataset_id.clone(), ds);
    Ok(FetchResult {
        dataset_id,
        rows: outcome.rows,
        requested_per_partition: max_per_partition,
        memory_budget_hit: outcome.memory_budget_hit,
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
