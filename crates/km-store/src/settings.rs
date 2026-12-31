//! `settings.json`（schemaVersion 1；v1.3 起含 `theme`）。

use km_core::error::KmResult;
use km_core::model::Settings;

use crate::json_store::{JsonStore, LoadOutcome};

pub const FILE: &str = "settings.json";

pub fn load(json: &JsonStore) -> LoadOutcome<Settings> {
    let out = json.load::<Settings>(FILE);
    // 旧 settings.json（v1.3 之前）缺 theme：serde default 读为 system，并回写一次补齐字段
    if out.notice.is_none() {
        let path = json.dir().join(FILE);
        if let Ok(text) = std::fs::read_to_string(&path) {
            if let Ok(serde_json::Value::Object(obj)) =
                serde_json::from_str::<serde_json::Value>(&text)
            {
                if !obj.contains_key("theme") {
                    let _ = save(json, &out.value);
                }
            }
        }
    }
    out
}

pub fn save(json: &JsonStore, value: &Settings) -> KmResult<()> {
    json.save(FILE, value)
}
