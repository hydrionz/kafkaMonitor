//! 连接管理命令（02 §7.3 #6–#12；BR-C01~C10）。

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use km_core::error::{KmError, KmResult};
use km_core::model::{
    ClusterInfo, ConnectionDetail, ConnectionDraft, ConnectionStatus, ConnectionSummary,
    NoticeLevel, SecretInput, SecurityProtocol, TestResult,
};
use km_core::rules::validate::{normalize_draft, validate_connection_draft, validate_job_id};
use km_core::time_util::iso_now;
use km_kafka::session::{ClusterSession, Timeouts};
use tauri::{AppHandle, State};

use crate::commands::{join_err, merge_secrets, provided_secrets, stored_secrets, summary_of};
use crate::events;
use crate::state::AppState;

fn draft_from_detail(c: &ConnectionDetail) -> ConnectionDraft {
    ConnectionDraft {
        id: Some(c.id.clone()),
        name: c.name.clone(),
        bootstrap_servers: c.bootstrap_servers.clone(),
        kafka_version: c.kafka_version,
        security_protocol: c.security_protocol,
        sasl: c.sasl.clone(),
        tls: c.tls.clone(),
        advanced_props: c.advanced_props.clone(),
        note: c.note.clone(),
        schema_registry_id: c.schema_registry_id.clone(),
    }
}

fn detail_from_draft(
    id: String,
    n: ConnectionDraft,
    created_at: String,
    updated_at: String,
) -> ConnectionDetail {
    ConnectionDetail {
        id,
        name: n.name,
        bootstrap_servers: n.bootstrap_servers,
        kafka_version: n.kafka_version,
        security_protocol: n.security_protocol,
        sasl: n.sasl,
        tls: n.tls,
        advanced_props: n.advanced_props,
        note: n.note,
        schema_registry_id: n.schema_registry_id,
        created_at,
        updated_at,
    }
}

fn is_tls(protocol: SecurityProtocol) -> bool {
    matches!(protocol, SecurityProtocol::Ssl | SecurityProtocol::SaslSsl)
}

/// TLS 证书 / 私钥文件可读校验（BR-C04；MVP 仅 PEM，Q-16）；空路径跳过。
fn check_tls_files(draft: &ConnectionDraft) -> KmResult<()> {
    if !is_tls(draft.security_protocol) {
        return Ok(());
    }
    let Some(tls) = &draft.tls else {
        return Ok(());
    };
    let checks: [(&str, &Option<String>, &str); 3] = [
        ("caPath", &tls.ca_path, "CA 证书文件"),
        ("clientCertPath", &tls.client_cert_path, "客户端证书文件"),
        ("clientKeyPath", &tls.client_key_path, "客户端私钥文件"),
    ];
    for (field, path, label) in checks {
        let Some(p) = path.as_deref().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
            continue;
        };
        let p = PathBuf::from(p);
        if std::fs::File::open(&p).is_err() {
            return Err(
                KmError::invalid_input(format!("{label}不可读：{}", p.display()))
                    .field(field)
                    .hint("请确认路径存在且为 PEM 格式"),
            );
        }
    }
    Ok(())
}

#[tauri::command]
pub fn connections_list(app: AppHandle, state: State<'_, AppState>) -> Vec<ConnectionSummary> {
    let out = state.store.load_connections();
    if let Some(n) = out.notice {
        events::emit_app_notice(&app, NoticeLevel::Warn, n.message, n.hint);
    }
    out.value
        .iter()
        .map(|d| summary_of(d, state.secrets_available))
        .collect()
}

#[tauri::command]
pub fn connection_get(
    app: AppHandle,
    state: State<'_, AppState>,
    id: String,
) -> KmResult<ConnectionDetail> {
    let out = state.store.load_connections();
    if let Some(n) = out.notice {
        events::emit_app_notice(&app, NoticeLevel::Warn, n.message, n.hint);
    }
    out.value
        .into_iter()
        .find(|d| d.id == id)
        .ok_or_else(|| KmError::unknown("连接不存在或已删除").hint("请刷新连接列表后重试"))
}

#[tauri::command]
pub fn connection_save(
    app: AppHandle,
    state: State<'_, AppState>,
    draft: ConnectionDraft,
    secrets: Option<SecretInput>,
) -> KmResult<ConnectionSummary> {
    let loaded = state.store.load_connections();
    if let Some(n) = loaded.notice {
        events::emit_app_notice(&app, NoticeLevel::Warn, n.message, n.hint);
    }
    let mut list = loaded.value;
    let existing = draft
        .id
        .as_ref()
        .and_then(|id| list.iter().find(|c| &c.id == id).cloned());
    let provided = provided_secrets(secrets.as_ref());
    let stored = stored_secrets(
        state.secrets_available,
        existing.as_ref().map(|c| c.id.as_str()),
    );
    validate_connection_draft(
        &draft,
        provided.has_sasl_password() || stored.has_sasl_password(),
    )?;
    check_tls_files(&draft)?;
    let normalized = normalize_draft(&draft);
    let now = iso_now();
    let detail = match existing {
        Some(cur) => detail_from_draft(
            cur.id.clone(),
            normalized,
            cur.created_at.clone(),
            now.clone(),
        ),
        None => {
            let id = uuid::Uuid::new_v4().to_string();
            detail_from_draft(id, normalized, now.clone(), now.clone())
        }
    };

    // 凭据写入：仅非空输入才覆盖；凭据库不可用时不落盘（BR-C07/C08）
    if state.secrets_available {
        if let Some(pw) = &provided.sasl_password {
            km_store::secrets::set(&detail.id, km_store::secrets::SASL_PASSWORD, pw)?;
        }
        if let Some(pw) = &provided.ssl_key_password {
            km_store::secrets::set(&detail.id, km_store::secrets::SSL_KEY_PASSWORD, pw)?;
        }
    } else if provided.has_sasl_password() || provided.has_ssl_key_password() {
        events::emit_app_notice(
            &app,
            NoticeLevel::Warn,
            "操作系统凭据库不可用：密码仅本次会话有效，不会被保存",
            Some("连接配置已保存；下次连接或测试时需重新输入密码".to_string()),
        );
    }

    if let Some(pos) = list.iter().position(|c| c.id == detail.id) {
        list[pos] = detail.clone();
    } else {
        list.push(detail.clone());
    }
    state.store.save_connections(&list)?;
    Ok(summary_of(&detail, state.secrets_available))
}

#[tauri::command]
pub fn connection_delete(app: AppHandle, state: State<'_, AppState>, id: String) -> KmResult<()> {
    let mut list = state.store.load_connections().value;
    let before = list.len();
    list.retain(|c| c.id != id);
    if list.len() == before {
        return Err(KmError::unknown("连接不存在或已删除").hint("请刷新连接列表后重试"));
    }
    state.store.save_connections(&list)?;
    km_store::secrets::delete_all_for_connection(&id);
    state.store.remove_connection_prefs(&id)?;
    state.disconnect(&app, &id);
    Ok(())
}

#[tauri::command]
pub async fn connection_test(
    state: State<'_, AppState>,
    draft: ConnectionDraft,
    secrets: Option<SecretInput>,
    job_id: String,
) -> KmResult<TestResult> {
    validate_job_id(&job_id)?;
    let settings = state.settings_snapshot();
    let provided = provided_secrets(secrets.as_ref());
    let stored = stored_secrets(state.secrets_available, draft.id.as_deref());
    let merged = merge_secrets(provided, stored);
    let validation = validate_connection_draft(&draft, merged.has_sasl_password())
        .and_then(|_| check_tls_files(&draft));
    if let Err(mut err) = validation {
        if err.hint.is_none() {
            err.hint = Some("请修正表单后再测试".to_string());
        }
        return Ok(TestResult {
            ok: false,
            broker_count: None,
            cluster_id: None,
            elapsed_ms: 0,
            error: Some(err),
        });
    }
    let normalized = normalize_draft(&draft);
    let detail = detail_from_draft(
        draft.id.clone().unwrap_or_default(),
        normalized,
        String::new(),
        String::new(),
    );
    let timeouts = Timeouts {
        connect_timeout_ms: settings.connect_timeout_ms,
        send_timeout_ms: settings.send_timeout_ms,
    };
    let started = Instant::now();
    let result = tokio::task::spawn_blocking(move || -> KmResult<(u32, Option<String>)> {
        let session = ClusterSession::new(detail, merged, timeouts)?;
        session.probe(Duration::from_millis(timeouts.connect_timeout_ms))
    })
    .await
    .map_err(join_err)?;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    match result {
        Ok((broker_count, cluster_id)) => Ok(TestResult {
            ok: true,
            broker_count: Some(broker_count),
            cluster_id,
            elapsed_ms,
            error: None,
        }),
        Err(mut err) => {
            if err.hint.is_none() {
                err.hint = Some("请检查地址端口、认证信息与网络后重试".to_string());
            }
            Ok(TestResult {
                ok: false,
                broker_count: None,
                cluster_id: None,
                elapsed_ms,
                error: Some(err),
            })
        }
    }
}

#[tauri::command]
pub async fn cluster_connect(
    app: AppHandle,
    state: State<'_, AppState>,
    id: String,
    secrets: Option<SecretInput>,
) -> KmResult<ClusterInfo> {
    let conn = state.connection_detail(&id)?;
    let provided = provided_secrets(secrets.as_ref());
    let stored = stored_secrets(state.secrets_available, Some(&conn.id));
    let merged = merge_secrets(provided, stored);
    let draft = draft_from_detail(&conn);
    let validation = validate_connection_draft(&draft, merged.has_sasl_password())
        .and_then(|_| check_tls_files(&draft));
    if let Err(mut err) = validation {
        if err.hint.is_none() {
            err.hint = Some("请编辑连接配置后重试".to_string());
        }
        events::emit_connection_status(&app, &id, ConnectionStatus::Failed, Some(err.clone()));
        return Err(err);
    }
    let settings = state.settings_snapshot();
    let timeouts = Timeouts {
        connect_timeout_ms: settings.connect_timeout_ms,
        send_timeout_ms: settings.send_timeout_ms,
    };
    events::emit_connection_status(&app, &id, ConnectionStatus::Connecting, None);
    state.sessions.remove(&id);
    let conn_c = conn.clone();
    let merged_c = merged.clone();
    let result = tokio::task::spawn_blocking(
        move || -> KmResult<(Arc<ClusterSession>, u32, Option<String>)> {
            let session = ClusterSession::new(conn_c, merged_c, timeouts)?;
            let (brokers, cluster_id) =
                session.probe(Duration::from_millis(timeouts.connect_timeout_ms))?;
            Ok((Arc::new(session), brokers, cluster_id))
        },
    )
    .await;
    let outcome = match result {
        Ok(r) => r,
        Err(e) => Err(join_err(e)),
    };
    match outcome {
        Ok((session, brokers, cluster_id)) => {
            let info = session.cluster_info(brokers, cluster_id);
            state.sessions.insert(id.clone(), session);
            state.failed_connections.remove(&id);
            events::emit_connection_status(&app, &id, ConnectionStatus::Connected, None);
            Ok(info)
        }
        Err(err) => {
            events::emit_connection_status(&app, &id, ConnectionStatus::Failed, Some(err.clone()));
            Err(err)
        }
    }
}

#[tauri::command]
pub fn cluster_disconnect(app: AppHandle, state: State<'_, AppState>, id: String) -> KmResult<()> {
    state.disconnect(&app, &id);
    Ok(())
}
