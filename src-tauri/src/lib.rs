//! Tauri 应用层（02 §4 / §7）：注册 31 条 IPC 命令与 3 类事件，导出 tauri-specta TS 绑定。
//!
//! 绑定导出：`cargo test -p kafka-monitor export_typescript_bindings` → `src/ipc/bindings.ts`。

mod commands;
mod events;
mod jobs;
mod state;

use tauri::Manager;
use tauri_specta::{collect_commands, collect_events, Builder};

fn builder() -> Builder<tauri::Wry> {
    Builder::<tauri::Wry>::new()
        // 契约中所有 offset 类 i64 均以十进制字符串过 IPC（BR-B05）；剩余 64 位整数仅为
        // 毫秒时间戳（< 2^53）、字节数与超时/耗时（小整数），不会丢精度，故按 number 导出。
        .dangerously_cast_bigints_to_number()
        // 生成单一 DTO 类型（不拆 _Serialize/_Deserialize 两套），与 02 §7.5 的 TS 定义一致。
        .disable_serde_phases()
        .commands(collect_commands![
            commands::settings::app_info,
            commands::settings::settings_get,
            commands::settings::settings_update,
            commands::settings::ui_state_get,
            commands::settings::ui_state_save,
            commands::connections::connections_list,
            commands::connections::connection_get,
            commands::connections::connection_save,
            commands::connections::connection_delete,
            commands::connections::connection_test,
            commands::connections::cluster_connect,
            commands::connections::cluster_disconnect,
            commands::browser::cluster_brokers,
            commands::browser::topics_list,
            commands::browser::topic_partitions,
            commands::browser::topic_properties,
            commands::topics::topic_create,
            commands::topics::topic_prefs_get,
            commands::topics::topic_prefs_save,
            commands::groups::groups_list,
            commands::groups::group_detail,
            commands::messages::messages_fetch,
            commands::messages::messages_cancel,
            commands::messages::dataset_release,
            commands::messages::message_render,
            commands::messages::messages_filter,
            commands::messages::message_save,
            commands::send::message_send,
            commands::send::message_send_batch,
            commands::send::batch_retry,
            commands::send::job_close,
            commands::messages::messages_export,
            commands::messages::messages_sort,
            commands::send::send_file_load,
            commands::send::file_load_text,
        ])
        .events(collect_events![
            events::ConnectionStatusEvent,
            events::JobProgressEvent,
            events::AppNotice,
        ])
}

pub fn run() {
    let builder = builder();
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .invoke_handler(builder.invoke_handler())
        .setup(move |app| {
            builder.mount_events(app)?;
            state::init_state(app)?;
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error while building tauri application");
    app.run(|app_handle, event| {
        if matches!(
            event,
            tauri::RunEvent::ExitRequested { .. } | tauri::RunEvent::Exit
        ) {
            if let Some(state) = app_handle.try_state::<state::AppState>() {
                state.shutdown();
            }
        }
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn export_typescript_bindings() {
        super::builder()
            .export(
                specta_typescript::Typescript::default(),
                "../src/ipc/bindings.ts",
            )
            .expect("export Typescript bindings");
    }
}
