//! 消费组命令（02 §7.3 #20–#21；GROUP-01~03；实现路径见 02 §8.6）。

use km_core::error::KmResult;
use km_core::model::{GroupDetail, GroupSummary};
use tauri::{AppHandle, State};

use crate::commands::{join_err, observe};
use crate::state::AppState;

#[tauri::command]
pub async fn groups_list(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
) -> KmResult<Vec<GroupSummary>> {
    let session = state.session(&connection_id)?;
    let res = tokio::task::spawn_blocking(move || km_kafka::groups::list_groups(&session))
        .await
        .map_err(join_err)?;
    observe(&app, &state, &connection_id, &res);
    res
}

#[tauri::command]
pub async fn group_detail(
    app: AppHandle,
    state: State<'_, AppState>,
    connection_id: String,
    group_id: String,
) -> KmResult<GroupDetail> {
    let session = state.session(&connection_id)?;
    let res =
        tokio::task::spawn_blocking(move || km_kafka::groups::group_detail(&session, &group_id))
            .await
            .map_err(join_err)?;
    observe(&app, &state, &connection_id, &res);
    res
}
