//! 应用状态（02 §4.2 / §4.3）：会话、数据集、任务注册表、设置与日志。

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use dashmap::DashMap;
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{ConnectionDetail, ConnectionStatus, NoticeLevel, Settings, StoredRecord};
use km_kafka::session::ClusterSession;
use km_store::Store;
use tauri::{AppHandle, Manager};

use crate::events;
use crate::jobs::JobRegistry;

pub struct Dataset {
    pub id: String,
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub records: Vec<StoredRecord>,
    /// 拉取时是否触及 64 MiB 预算上限（OPT-04 导出回显 datasetTruncated）
    pub memory_budget_hit: bool,
}

pub struct AppState {
    pub store: Store,
    pub config_dir: PathBuf,
    pub log_dir: PathBuf,
    pub settings: RwLock<Settings>,
    pub secrets_available: bool,
    pub sessions: DashMap<String, Arc<ClusterSession>>,
    pub datasets: DashMap<String, Arc<Dataset>>,
    pub jobs: JobRegistry,
    pub dataset_seq: AtomicU64,
    /// 运行期进入 failed 的连接（用于操作成功时恢复 connected 事件）
    pub failed_connections: DashMap<String, ()>,
    #[allow(dead_code)]
    pub log_guard: Mutex<Option<km_store::logging::LogGuard>>,
}

pub fn is_connection_class(err: &KmError) -> bool {
    matches!(
        err.code,
        ErrorCode::BrokerUnavailable
            | ErrorCode::ConnectionTimeout
            | ErrorCode::ConnectionRefused
            | ErrorCode::DnsFailure
            | ErrorCode::TlsError
            | ErrorCode::AuthFailed
    )
}

impl AppState {
    pub fn settings_snapshot(&self) -> Settings {
        self.settings
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn session(&self, connection_id: &str) -> KmResult<Arc<ClusterSession>> {
        self.sessions
            .get(connection_id)
            .map(|r| r.value().clone())
            .ok_or_else(|| {
                KmError::new(ErrorCode::BrokerUnavailable, "连接未建立或已断开")
                    .hint("请先连接集群后重试")
                    .retryable()
            })
    }

    pub fn connection_detail(&self, id: &str) -> KmResult<ConnectionDetail> {
        self.store
            .load_connections()
            .value
            .into_iter()
            .find(|c| c.id == id)
            .ok_or_else(|| KmError::unknown("连接不存在或已删除").hint("请刷新连接列表后重试"))
    }

    pub fn next_dataset_id(&self) -> String {
        format!("ds-{}", self.dataset_seq.fetch_add(1, Ordering::SeqCst) + 1)
    }

    /// 运行期操作返回连接类错误 → 状态置 failed 并广播（EX-07 / 02 §4.3）。
    pub fn note_err(&self, app: &AppHandle, connection_id: &str, err: &KmError) {
        if is_connection_class(err) {
            self.failed_connections
                .insert(connection_id.to_string(), ());
            events::emit_connection_status(
                app,
                connection_id,
                ConnectionStatus::Failed,
                Some(err.clone()),
            );
        }
    }

    /// 任意节点刷新成功 → 从 failed 恢复为 connected。
    pub fn note_ok(&self, app: &AppHandle, connection_id: &str) {
        if self.failed_connections.remove(connection_id).is_some() {
            events::emit_connection_status(app, connection_id, ConnectionStatus::Connected, None);
        }
    }

    /// 断开连接：取消该连接下全部 job、释放数据集、销毁会话（02 §4.3）。
    pub fn disconnect(&self, app: &AppHandle, connection_id: &str) {
        self.sessions.remove(connection_id);
        self.jobs.cancel_for_connection(connection_id);
        let keys: Vec<String> = self
            .datasets
            .iter()
            .filter(|e| e.value().connection_id == connection_id)
            .map(|e| e.key().clone())
            .collect();
        for k in keys {
            self.datasets.remove(&k);
        }
        self.failed_connections.remove(connection_id);
        events::emit_connection_status(app, connection_id, ConnectionStatus::Disconnected, None);
    }

    /// 应用退出清理（NFR-REL-04）。
    pub fn shutdown(&self) {
        self.jobs.cancel_all();
        self.datasets.clear();
        self.sessions.clear();
    }
}

pub fn init_state(app: &mut tauri::App) -> Result<(), Box<dyn std::error::Error>> {
    let config_dir = app.path().app_config_dir()?;
    let log_dir = app.path().app_log_dir()?;
    let store = Store::new(config_dir.clone());

    let loaded_settings = store.load_settings();
    let settings = loaded_settings.value.clone();
    let log_guard = km_store::logging::init(&log_dir, settings.log_level);
    let secrets_available = km_store::secrets::available();

    let connections_loaded = store.load_connections();
    let prefs_notice = store.check_topic_prefs();
    let ui_notice = store.load_ui_state().notice;

    let state = AppState {
        store,
        config_dir,
        log_dir,
        settings: RwLock::new(settings),
        secrets_available,
        sessions: DashMap::new(),
        datasets: DashMap::new(),
        jobs: JobRegistry::new(),
        dataset_seq: AtomicU64::new(0),
        failed_connections: DashMap::new(),
        log_guard: Mutex::new(log_guard),
    };
    let handle = app.handle().clone();
    let config_dir_display = state.config_dir.display().to_string();
    let log_dir_display = state.log_dir.display().to_string();
    app.manage(state);

    if let Some(n) = loaded_settings.notice {
        events::emit_app_notice(&handle, NoticeLevel::Warn, n.message, n.hint);
    }
    if let Some(n) = connections_loaded.notice {
        events::emit_app_notice(&handle, NoticeLevel::Warn, n.message, n.hint);
    }
    if let Some(n) = prefs_notice {
        events::emit_app_notice(&handle, NoticeLevel::Warn, n.message, n.hint);
    }
    if let Some(n) = ui_notice {
        events::emit_app_notice(&handle, NoticeLevel::Warn, n.message, n.hint);
    }
    if !secrets_available {
        events::emit_app_notice(
            &handle,
            NoticeLevel::Warn,
            "操作系统凭据库不可用：密码仅本次会话有效，不会被保存",
            Some(
                "请检查系统凭据服务（Windows 凭据管理器 / macOS Keychain / Linux Secret Service）"
                    .to_string(),
            ),
        );
    }
    tracing::info!(config_dir = %config_dir_display, log_dir = %log_dir_display, "Kafka Monitor 启动");
    Ok(())
}
