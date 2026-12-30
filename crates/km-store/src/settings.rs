//! `settings.json`（schemaVersion 1）。

use km_core::error::KmResult;
use km_core::model::Settings;

use crate::json_store::{JsonStore, LoadOutcome};

pub const FILE: &str = "settings.json";

pub fn load(json: &JsonStore) -> LoadOutcome<Settings> {
    json.load::<Settings>(FILE)
}

pub fn save(json: &JsonStore, value: &Settings) -> KmResult<()> {
    json.save(FILE, value)
}
