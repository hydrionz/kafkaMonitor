//! `ui-state.json`（schemaVersion 1）：窗口位置/大小、侧栏宽、详情面板比例、列宽。

use km_core::error::KmResult;
use km_core::model::UiState;

use crate::json_store::{JsonStore, LoadOutcome};

pub const FILE: &str = "ui-state.json";

pub fn load(json: &JsonStore) -> LoadOutcome<UiState> {
    let out = json.load::<UiState>(FILE);
    LoadOutcome {
        value: out.value,
        notice: out.notice,
    }
}

pub fn save(json: &JsonStore, value: &UiState) -> KmResult<()> {
    json.save(FILE, value)
}
