//! 事件负载与发送（02 §7.4）：`connection://status` / `job://progress` / `app://notice`。

use km_core::error::KmError;
use km_core::model::{ConnectionStatus, JobPhase, NoticeLevel};
use serde::{Deserialize, Serialize};
use specta::Type;
use tauri::AppHandle;
use tauri_specta::Event;

#[derive(Debug, Clone, Serialize, Deserialize, Type, Event)]
#[tauri_specta(event_name = "connection://status")]
pub struct ConnectionStatusEvent {
    pub connection_id: String,
    pub status: ConnectionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<KmError>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type, Event)]
#[tauri_specta(event_name = "job://progress")]
pub struct JobProgressEvent {
    pub job_id: String,
    pub phase: JobPhase,
    pub done: u64,
    pub total: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type, Event)]
#[tauri_specta(event_name = "app://notice")]
pub struct AppNotice {
    pub level: NoticeLevel,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

pub fn emit_connection_status(
    app: &AppHandle,
    connection_id: &str,
    status: ConnectionStatus,
    error: Option<KmError>,
) {
    let _ = ConnectionStatusEvent {
        connection_id: connection_id.to_string(),
        status,
        error,
    }
    .emit(app);
}

pub fn emit_job_progress(app: &AppHandle, job_id: &str, phase: JobPhase, done: u64, total: u64) {
    let _ = JobProgressEvent {
        job_id: job_id.to_string(),
        phase,
        done,
        total,
    }
    .emit(app);
}

pub fn emit_app_notice(
    app: &AppHandle,
    level: NoticeLevel,
    message: impl Into<String>,
    hint: Option<String>,
) {
    let _ = AppNotice {
        level,
        message: message.into(),
        hint,
    }
    .emit(app);
}
