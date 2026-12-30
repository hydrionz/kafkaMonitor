//! 集群浏览命令（02 §7.3 #13–#16；BROWSE-02/04/05/06）。

use km_core::constants::ADMIN_OP_TIMEOUT;
use km_core::error::KmResult;
use km_core::model::{BrokerInfo, PartitionInfo, TopicProperties, TopicSummary};
use km_kafka::admin;
use tauri::{AppHandle, State};

use crate::commands::{join_err, observe};
use crate::state::AppState;

#[tauri::command]
pub async fn cluster_brokers(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
) -> KmResult<Vec<BrokerInfo>> {
    let session = state.session(&connection_id)?;
    let res = tokio::task::spawn_blocking(move || admin::list_brokers(&session, ADMIN_OP_TIMEOUT))
        .await
        .map_err(join_err)?;
    observe(&app, &state, &connection_id, &res);
    res
}

#[tauri::command]
pub async fn topics_list(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
) -> KmResult<Vec<TopicSummary>> {
    let session = state.session(&connection_id)?;
    let res = tokio::task::spawn_blocking(move || admin::list_topics(&session, ADMIN_OP_TIMEOUT))
        .await
        .map_err(join_err)?;
    observe(&app, &state, &connection_id, &res);
    res
}

#[tauri::command]
pub async fn topic_partitions(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
    topic: String,
) -> KmResult<Vec<PartitionInfo>> {
    let session = state.session(&connection_id)?;
    let res = tokio::task::spawn_blocking(move || {
        admin::topic_partitions(&session, &topic, ADMIN_OP_TIMEOUT)
    })
    .await
    .map_err(join_err)?;
    observe(&app, &state, &connection_id, &res);
    res
}

#[tauri::command]
pub async fn topic_properties(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
    topic: String,
) -> KmResult<TopicProperties> {
    let session = state.session(&connection_id)?;
    let s_base = session.clone();
    let t_base = topic.clone();
    let base_res =
        tokio::task::spawn_blocking(move || admin::topic_base(&s_base, &t_base, ADMIN_OP_TIMEOUT))
            .await
            .map_err(join_err);
    let base = match base_res {
        Ok(Ok(b)) => b,
        Ok(Err(e)) => {
            state.note_err(&app, &connection_id, &e);
            return Err(e);
        }
        Err(e) => return Err(e),
    };
    let configs = match admin::describe_topic_configs(&session, &topic, ADMIN_OP_TIMEOUT).await {
        Ok(c) => c,
        Err(e) => {
            state.note_err(&app, &connection_id, &e);
            return Err(e);
        }
    };
    state.note_ok(&app, &connection_id);
    Ok(admin::assemble_topic_properties(base, configs))
}
