//! Tauri IPC 命令（02 §7.3 #1–#31）。

pub mod browser;
pub mod connections;
pub mod groups;
pub mod messages;
pub mod send;
pub mod settings;
pub mod topics;

use km_core::error::{KmError, KmResult};
use km_core::model::{ConnectionDetail, ConnectionSummary, SecretInput};
use km_kafka::session::ResolvedSecrets;
use tauri::AppHandle;

use crate::state::AppState;

/// 统一记录运行期结果：连接类错误 → failed 事件；成功后从 failed 恢复 connected。
pub(crate) fn observe<T>(
    app: &AppHandle,
    state: &AppState,
    connection_id: &str,
    res: &KmResult<T>,
) {
    match res {
        Ok(_) => state.note_ok(app, connection_id),
        Err(e) => state.note_err(app, connection_id, e),
    }
}

pub(crate) fn join_err(e: tokio::task::JoinError) -> KmError {
    KmError::unknown(format!("后台任务执行失败：{e}"))
        .retryable()
        .hint("请重试；若持续失败请查看日志")
}

pub(crate) fn provided_secrets(input: Option<&SecretInput>) -> ResolvedSecrets {
    match input {
        Some(s) => ResolvedSecrets {
            sasl_password: s.sasl_password.clone().filter(|v| !v.is_empty()),
            ssl_key_password: s.ssl_key_password.clone().filter(|v| !v.is_empty()),
        },
        None => ResolvedSecrets::default(),
    }
}

pub(crate) fn stored_secrets(
    secrets_available: bool,
    connection_id: Option<&str>,
) -> ResolvedSecrets {
    let Some(id) = connection_id.filter(|id| !id.is_empty()) else {
        return ResolvedSecrets::default();
    };
    if !secrets_available {
        return ResolvedSecrets::default();
    }
    ResolvedSecrets {
        sasl_password: km_store::secrets::get(id, km_store::secrets::SASL_PASSWORD)
            .ok()
            .flatten()
            .filter(|v| !v.is_empty()),
        ssl_key_password: km_store::secrets::get(id, km_store::secrets::SSL_KEY_PASSWORD)
            .ok()
            .flatten()
            .filter(|v| !v.is_empty()),
    }
}

pub(crate) fn merge_secrets(provided: ResolvedSecrets, stored: ResolvedSecrets) -> ResolvedSecrets {
    ResolvedSecrets {
        sasl_password: provided.sasl_password.or(stored.sasl_password),
        ssl_key_password: provided.ssl_key_password.or(stored.ssl_key_password),
    }
}

pub(crate) fn summary_of(d: &ConnectionDetail, secrets_available: bool) -> ConnectionSummary {
    let stored = stored_secrets(secrets_available, Some(&d.id));
    ConnectionSummary {
        id: d.id.clone(),
        name: d.name.clone(),
        bootstrap_servers: d.bootstrap_servers.clone(),
        security_protocol: d.security_protocol,
        has_sasl_password: stored.has_sasl_password(),
        has_ssl_key_password: stored.has_ssl_key_password(),
        updated_at: d.updated_at.clone(),
    }
}
