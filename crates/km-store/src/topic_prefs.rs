//! `topic-prefs.json`（schemaVersion 1）：`{ "prefs": { "<connectionId>": { "<topic>": TopicPrefs } } }`。

use std::collections::BTreeMap;

use km_core::error::KmResult;
use km_core::model::TopicPrefs;
use serde::{Deserialize, Serialize};

use crate::json_store::{JsonStore, LoadOutcome};

pub const FILE: &str = "topic-prefs.json";

pub type TopicPrefsMap = BTreeMap<String, BTreeMap<String, TopicPrefs>>;

#[derive(Debug, Default, Serialize, Deserialize)]
struct TopicPrefsBody {
    #[serde(default)]
    prefs: TopicPrefsMap,
}

pub fn load(json: &JsonStore) -> LoadOutcome<TopicPrefsMap> {
    let out = json.load::<TopicPrefsBody>(FILE);
    LoadOutcome {
        value: out.value.prefs,
        notice: out.notice,
    }
}

pub fn save(json: &JsonStore, prefs: &TopicPrefsMap) -> KmResult<()> {
    json.save(
        FILE,
        &TopicPrefsBody {
            prefs: prefs.clone(),
        },
    )
}
