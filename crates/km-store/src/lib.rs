//! km-store：JSON 文件原子读写（schemaVersion + 损坏备份）、凭据存取（keyring）、日志初始化。

pub mod connections;
pub mod json_store;
pub mod logging;
pub mod secrets;
pub mod settings;
pub mod topic_prefs;
pub mod ui_state;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use km_core::error::KmResult;
use km_core::model::{ConnectionDetail, Settings, TopicPrefs, UiState};

use crate::json_store::{JsonStore, LoadOutcome, StoreNotice};

/// 存储门面：所有写操作经内部 `Mutex` 串行化（02 §6.1 写入协议 4）。
pub struct Store {
    json: JsonStore,
    lock: Mutex<()>,
}

impl Store {
    pub fn new(config_dir: PathBuf) -> Self {
        Self {
            json: JsonStore::new(config_dir),
            lock: Mutex::new(()),
        }
    }

    pub fn config_dir(&self) -> &std::path::Path {
        self.json.dir()
    }

    // ---- connections.json ----

    pub fn load_connections(&self) -> LoadOutcome<Vec<ConnectionDetail>> {
        connections::load(&self.json)
    }

    pub fn save_connections(&self, list: &[ConnectionDetail]) -> KmResult<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        connections::save(&self.json, list)
    }

    // ---- settings.json ----

    pub fn load_settings(&self) -> LoadOutcome<Settings> {
        settings::load(&self.json)
    }

    pub fn save_settings(&self, value: &Settings) -> KmResult<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        settings::save(&self.json, value)
    }

    // ---- topic-prefs.json ----

    /// 启动时探测 topic-prefs.json 是否需要损坏备份/降级通知（不返回内容）。
    pub fn check_topic_prefs(&self) -> Option<StoreNotice> {
        topic_prefs::load(&self.json).notice
    }

    pub fn get_topic_prefs(&self, connection_id: &str, topic: &str) -> LoadOutcome<TopicPrefs> {
        let loaded = topic_prefs::load(&self.json);
        let value = loaded
            .value
            .get(connection_id)
            .and_then(|topics| topics.get(topic))
            .cloned()
            .unwrap_or_default();
        LoadOutcome {
            value,
            notice: loaded.notice,
        }
    }

    pub fn set_topic_prefs(
        &self,
        connection_id: &str,
        topic: &str,
        prefs: &TopicPrefs,
    ) -> KmResult<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut map = topic_prefs::load(&self.json).value;
        map.entry(connection_id.to_string())
            .or_default()
            .insert(topic.to_string(), prefs.clone());
        topic_prefs::save(&self.json, &map)
    }

    /// 删除连接时清理该连接命名空间（BR-T05）。
    pub fn remove_connection_prefs(&self, connection_id: &str) -> KmResult<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut map: BTreeMap<String, BTreeMap<String, TopicPrefs>> =
            topic_prefs::load(&self.json).value;
        if map.remove(connection_id).is_some() {
            topic_prefs::save(&self.json, &map)?;
        }
        Ok(())
    }

    // ---- ui-state.json ----

    pub fn load_ui_state(&self) -> LoadOutcome<UiState> {
        ui_state::load(&self.json)
    }

    pub fn save_ui_state(&self, state: &UiState) -> KmResult<()> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        ui_state::save(&self.json, state)
    }
}

pub use json_store::StoreNotice as NoticePayload;

#[allow(dead_code)]
fn _notice_is_exported(_: Option<StoreNotice>) {}
