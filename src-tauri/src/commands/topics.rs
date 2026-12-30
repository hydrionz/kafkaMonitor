//! Topic 管理命令（02 §7.3 #17–#19；TOPIC-01/05）。

use km_core::constants::ADMIN_OP_TIMEOUT;
use km_core::error::{KmError, KmResult};
use km_core::model::{CreateTopicRequest, NoticeLevel, TopicPrefs, TopicProperties};
use km_core::rules::validate::validate_create_topic;
use km_kafka::admin;
use km_kafka::error_map::Stage;
use tauri::{AppHandle, State};

use crate::commands::join_err;
use crate::events;
use crate::state::AppState;

#[tauri::command]
pub async fn topic_create(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
    req: CreateTopicRequest,
) -> KmResult<TopicProperties> {
    let session = state.session(&connection_id)?;

    // 校验（BR-T02）：以 Broker 数校验副本数上限
    let req_c = req.clone();
    let s_val = session.clone();
    let validated = tokio::task::spawn_blocking(move || -> KmResult<()> {
        let md = s_val
            .client()
            .fetch_metadata(None, ADMIN_OP_TIMEOUT)
            .map_err(|e| s_val.map_kafka_err(&e, Stage::Admin))?;
        let brokers = md.brokers().len() as u32;
        validate_create_topic(&req_c, Some(brokers))
    })
    .await
    .map_err(join_err)?;
    validated?;

    // CreateTopics（Async Admin）
    if let Err(e) = admin::create_topic(&session, &req, ADMIN_OP_TIMEOUT).await {
        state.note_err(&app, &connection_id, &e);
        return Err(e);
    }

    // 新建 Topic 后等待元数据/Leader 就绪（W0 04 §6.3 短重试）
    let s_wait = session.clone();
    let topic = req.name.clone();
    let t_wait = topic.clone();
    tokio::task::spawn_blocking(move || admin::wait_topic_ready(&s_wait, &t_wait, ADMIN_OP_TIMEOUT))
        .await
        .map_err(join_err)??;

    // 返回 TopicProperties（属性可能需短暂等待 DescribeConfigs 可见，失败时返回元数据基础 + 空配置）
    let s_base = session.clone();
    let t_base = topic.clone();
    let base = match tokio::task::spawn_blocking(move || {
        admin::topic_base(&s_base, &t_base, ADMIN_OP_TIMEOUT)
    })
    .await
    .map_err(join_err)?
    {
        Ok(b) => b,
        Err(e) => {
            state.note_err(&app, &connection_id, &e);
            return Err(e);
        }
    };
    let configs = match admin::describe_topic_configs(&session, &topic, ADMIN_OP_TIMEOUT).await {
        Ok(c) => c,
        Err(_) => Vec::new(),
    };
    state.note_ok(&app, &connection_id);
    Ok(admin::assemble_topic_properties(base, configs))
}

#[tauri::command]
pub fn topic_prefs_get(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
    topic: String,
) -> KmResult<TopicPrefs> {
    if connection_id.trim().is_empty() || topic.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 connection_id 或 topic"));
    }
    let out = state.store.get_topic_prefs(&connection_id, &topic);
    if let Some(n) = out.notice {
        events::emit_app_notice(&app, NoticeLevel::Warn, n.message, n.hint);
    }
    Ok(out.value)
}

#[tauri::command]
pub fn topic_prefs_save(
    state: State<'_, AppState>,
    connection_id: String,
    topic: String,
    prefs: TopicPrefs,
) -> KmResult<()> {
    if connection_id.trim().is_empty() || topic.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 connection_id 或 topic"));
    }
    state.store.set_topic_prefs(&connection_id, &topic, &prefs)
}
