//! 应用信息 / 设置 / 界面状态命令（02 §7.3 #1–#5）。

use km_core::error::KmResult;
use km_core::model::{AppInfo, NoticeLevel, Settings, SettingsPatch, UiState};
use km_core::rules::validate::{apply_settings_patch, validate_settings};
use tauri::{AppHandle, State};

use crate::events;
use crate::state::AppState;

#[tauri::command]
pub fn app_info(state: State<'_, AppState>) -> AppInfo {
    AppInfo {
        version: env!("CARGO_PKG_VERSION").to_string(),
        os: std::env::consts::OS.to_string(),
        config_dir: state.config_dir.display().to_string(),
        log_dir: state.log_dir.display().to_string(),
    }
}

#[tauri::command]
pub fn settings_get(state: State<'_, AppState>) -> Settings {
    state.settings_snapshot()
}

#[tauri::command]
pub fn settings_update(state: State<'_, AppState>, patch: SettingsPatch) -> KmResult<Settings> {
    let current = state.settings_snapshot();
    let next = apply_settings_patch(&current, &patch);
    validate_settings(&next)?;
    state.store.save_settings(&next)?;
    *state.settings.write().unwrap_or_else(|e| e.into_inner()) = next.clone();
    Ok(next)
}

#[tauri::command]
pub fn ui_state_get(app: AppHandle, state: State<'_, AppState>) -> UiState {
    let out = state.store.load_ui_state();
    if let Some(n) = out.notice {
        events::emit_app_notice(&app, NoticeLevel::Warn, n.message, n.hint);
    }
    out.value
}

#[tauri::command]
pub fn ui_state_save(
    app_state: State<'_, AppState>,
    state: UiState,
) -> KmResult<()> {
    app_state.store.save_ui_state(&state)
}
