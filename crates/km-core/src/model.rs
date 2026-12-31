//! 跨 IPC 的 DTO 与内部数据模型（严格对齐 02 §7.5 的字段名与枚举值；
//! 混合 snake_case / camelCase 是契约原文，不统一转换）。

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use specta::Type;

use crate::constants::{
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_FETCH_COUNT, DEFAULT_SEND_TIMEOUT_MS,
    DEFAULT_TIMESTAMP_FORMAT, DETAIL_RENDER_LIMIT_DEFAULT,
};
use crate::error::KmError;

// ---------------------------------------------------------------------------
// 基础枚举
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum ContentType {
    Auto,
    Hex,
    String,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SecurityProtocol {
    #[default]
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
pub enum SaslMechanism {
    #[serde(rename = "PLAIN")]
    Plain,
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Type)]
pub enum KafkaVersion {
    #[default]
    #[serde(rename = "auto")]
    Auto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum FieldMode {
    Text,
    Hex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum TimestampType {
    Create,
    Append,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum RenderFormat {
    Auto,
    Text,
    Hex,
    Json,
    Xml,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum BinaryFormat {
    String,
    Hex,
    File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum BatchMode {
    KeyValue,
    KeyOnly,
    ValueOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum FilterField {
    Offset,
    Key,
    Value,
    HeaderKey,
    HeaderValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum FilterMode {
    Substring,
    Regex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum GroupOffsetStatus {
    Ok,
    NoCommit,
    Expired,
    Anomaly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Type)]
pub enum Language {
    #[default]
    #[serde(rename = "zh-CN")]
    ZhCn,
}

/// OPT-07 主题（v1.3）：light | dark | system，默认 system。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    Light,
    Dark,
    #[default]
    System,
}

/// OPT-03 表头排序列（v1.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum SortColumn {
    Partition,
    Offset,
    Key,
    Value,
    Timestamp,
    Headers,
}

/// OPT-04 导出格式（v1.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum ExportFormat {
    RawBundle,
    Csv,
    Json,
}

/// OPT-06 文件加载目标字段（v1.3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum SendFileField {
    Key,
    Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    #[default]
    Info,
    Debug,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionStatus {
    Disconnected,
    Connecting,
    Connected,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum JobPhase {
    Fetch,
    Send,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
pub enum NoticeLevel {
    Info,
    Warn,
    Error,
}

// ---------------------------------------------------------------------------
// 应用信息 / 设置 / 界面状态
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct AppInfo {
    pub version: String,
    pub os: String,
    pub config_dir: String,
    pub log_dir: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub default_fetch_count: u32,
    pub detail_render_limit_bytes: u64,
    pub timestamp_format: String,
    pub connect_timeout_ms: u64,
    pub send_timeout_ms: u64,
    pub show_internal_topics: bool,
    pub language: Language,
    /// OPT-07（v1.3）：旧 settings.json 缺该字段时读取为 system，并在加载后回写。
    #[serde(default)]
    pub theme: Theme,
    pub log_level: LogLevel,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            default_fetch_count: DEFAULT_FETCH_COUNT,
            detail_render_limit_bytes: DETAIL_RENDER_LIMIT_DEFAULT,
            timestamp_format: DEFAULT_TIMESTAMP_FORMAT.to_string(),
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            send_timeout_ms: DEFAULT_SEND_TIMEOUT_MS,
            show_internal_topics: false,
            language: Language::ZhCn,
            theme: Theme::System,
            log_level: LogLevel::Info,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct SettingsPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_fetch_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail_render_limit_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub show_internal_topics: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<Language>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub theme: Option<Theme>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_level: Option<LogLevel>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct WindowState {
    pub width: u32,
    pub height: u32,
    #[serde(default)]
    pub x: Option<i32>,
    #[serde(default)]
    pub y: Option<i32>,
    pub maximized: bool,
}

impl Default for WindowState {
    fn default() -> Self {
        Self {
            width: 1280,
            height: 800,
            x: None,
            y: None,
            maximized: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct UiState {
    pub window: WindowState,
    pub sidebar_width: f64,
    pub detail_ratio: f64,
    pub column_widths: BTreeMap<String, BTreeMap<String, f64>>,
}

impl Default for UiState {
    fn default() -> Self {
        Self {
            window: WindowState::default(),
            sidebar_width: 280.0,
            detail_ratio: 0.42,
            column_widths: BTreeMap::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// 连接管理
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct SecretInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl_password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssl_key_password: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct SaslConfig {
    pub mechanism: SaslMechanism,
    pub username: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TlsConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_cert_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_key_path: Option<String>,
    pub verify_hostname: bool,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            ca_path: None,
            client_cert_path: None,
            client_key_path: None,
            verify_hostname: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionDraft {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub bootstrap_servers: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka_version: Option<KafkaVersion>,
    pub security_protocol: SecurityProtocol,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<SaslConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advanced_props: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_registry_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionSummary {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: String,
    pub security_protocol: SecurityProtocol,
    pub has_sasl_password: bool,
    pub has_ssl_key_password: bool,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionDetail {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka_version: Option<KafkaVersion>,
    pub security_protocol: SecurityProtocol,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<SaslConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advanced_props: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_registry_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Type)]
pub struct ClusterInfo {
    pub connection_id: String,
    #[serde(rename = "brokerCount")]
    pub broker_count: i64,
    #[serde(rename = "clusterId")]
    pub cluster_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TestResult {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    pub elapsed_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<KmError>,
}

// ---------------------------------------------------------------------------
// 浏览 / Topic
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TopicSummary {
    pub name: String,
    pub partition_count: u32,
    pub replication_factor: u32,
    pub internal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct PartitionInfo {
    pub partition: i32,
    pub leader: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub log_start: String,
    pub log_end: String,
    pub size_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TopicConfigItem {
    pub name: String,
    pub value: Option<String>,
    pub read_only: bool,
    pub is_default: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TopicProperties {
    pub name: String,
    pub internal: bool,
    pub partition_count: u32,
    pub replication_factor: u32,
    pub configs: Vec<TopicConfigItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct CreateTopicConfig {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct CreateTopicRequest {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    pub configs: Vec<CreateTopicConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct TopicPrefs {
    pub key_content_type: ContentType,
    pub value_content_type: ContentType,
}

impl Default for TopicPrefs {
    fn default() -> Self {
        Self {
            key_content_type: ContentType::Auto,
            value_content_type: ContentType::Auto,
        }
    }
}

// ---------------------------------------------------------------------------
// 消费组
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct GroupSummary {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub member_count: usize,
    pub total_lag: Option<String>,
    pub lag_known: bool,
    pub partitions_without_commit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct GroupAssignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct GroupMember {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    pub assignments: Vec<GroupAssignment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct GroupOffsetRow {
    pub topic: String,
    pub partition: i32,
    pub committed_offset: Option<String>,
    pub log_start: String,
    pub log_end: String,
    pub lag: Option<String>,
    pub status: GroupOffsetStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct Notice {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct GroupDetail {
    pub summary: GroupSummary,
    pub offsets: Vec<GroupOffsetRow>,
    pub members: Vec<GroupMember>,
    pub notices: Vec<Notice>,
}

// ---------------------------------------------------------------------------
// 消息拉取 / 渲染 / 过滤 / 保存
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FetchStart {
    Oldest,
    Newest,
    FromOffset {
        offset: String,
    },
    FromTimestamp {
        #[serde(rename = "timestampMs")]
        timestamp_ms: i64,
    },
    ToTimestamp {
        #[serde(rename = "timestampMs")]
        timestamp_ms: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct FetchRequest {
    /// 缺失/非法由后端校验返回 `KmError{code: invalid_input}`（02 v1.2 增补裁决）
    #[serde(default)]
    pub job_id: String,
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub start: FetchStart,
    #[serde(rename = "maxPerPartition")]
    pub max_per_partition: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct FieldPreview {
    pub is_null: bool,
    pub length: usize,
    pub mode: FieldMode,
    pub preview: String,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct HeaderPreview {
    pub key: String,
    pub value: FieldPreview,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct RecordRow {
    pub index: usize,
    pub partition: i32,
    pub offset: String,
    pub timestamp_ms: i64,
    pub timestamp_type: TimestampType,
    pub key: FieldPreview,
    pub value: FieldPreview,
    pub headers: Vec<HeaderPreview>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct FetchResult {
    pub dataset_id: String,
    pub rows: Vec<RecordRow>,
    pub requested_per_partition: u32,
    pub memory_budget_hit: bool,
    pub notices: Vec<Notice>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FieldRef {
    Key,
    Value,
    Header { index: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    pub json: bool,
    pub xml: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct RenderedField {
    pub content: String,
    pub total_bytes: u64,
    pub truncated: bool,
    pub format_applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    pub capabilities: Capabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct RenderRequest {
    pub dataset_id: String,
    pub index: usize,
    pub field: FieldRef,
    pub format: RenderFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct FilterCriteria {
    pub fields: Vec<FilterField>,
    pub mode: FilterMode,
    pub query: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct FilterRequest {
    pub dataset_id: String,
    pub criteria: FilterCriteria,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct FilterResult {
    pub matched_indices: Vec<usize>,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SaveRequest {
    pub dataset_id: String,
    pub index: usize,
    pub field: FieldRef,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct SaveResult {
    pub bytes_written: u64,
    pub path: String,
}

// ── v1.3（v0.2.0）：OPT-04 多选导出 / OPT-03 表头排序 / OPT-06 文件加载发送 ──

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct ExportRequest {
    pub dataset_id: String,
    pub indices: Vec<u32>,
    pub format: ExportFormat,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct ExportResult {
    pub record_count: u32,
    pub bytes_written: u64,
    pub path: String,
    pub dataset_truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SortRequest {
    pub dataset_id: String,
    pub indices: Vec<u32>,
    pub column: SortColumn,
    pub desc: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SortResult {
    pub indices: Vec<u32>,
    pub count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SendFileLoadRequest {
    /// 缺失/非法由后端校验返回 `KmError{code: invalid_input}`（02 v1.2 增补裁决）
    #[serde(default)]
    pub job_id: String,
    pub field: SendFileField,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct LoadedFile {
    pub file_id: String,
    pub path: String,
    pub size_bytes: u64,
    pub preview: FieldPreview,
}

/// v1.3 增补⑤（OPT-01，命令 #35）：批量发送导入文本文件。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct FileLoadTextRequest {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct LoadedTextFile {
    pub path: String,
    pub size_bytes: u64,
    pub text: String,
}

// ---------------------------------------------------------------------------
// 消息发送
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct BinaryInput {
    pub is_null: bool,
    pub format: BinaryFormat,
    pub text: String,
    /// OPT-06（v1.3）：`format == "file"` 时引用 `send_file_load` 返回的句柄。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
}

impl Default for BinaryInput {
    fn default() -> Self {
        Self {
            is_null: false,
            format: BinaryFormat::String,
            text: String::new(),
            file_id: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SendHeader {
    pub key: String,
    pub value: BinaryInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct SingleSendRequest {
    /// 缺失/非法由后端校验返回 `KmError{code: invalid_input}`（02 v1.2 增补裁决）
    #[serde(default)]
    pub job_id: String,
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub key: BinaryInput,
    pub value: BinaryInput,
    pub headers: Vec<SendHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct SendResult {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<KmError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct BatchSendRequest {
    /// 缺失/非法由后端校验返回 `KmError{code: invalid_input}`（02 v1.2 增补裁决）
    #[serde(default)]
    pub job_id: String,
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub mode: BatchMode,
    pub delimiter: String,
    #[serde(rename = "keyFormat")]
    pub key_format: BinaryFormat,
    #[serde(rename = "valueFormat")]
    pub value_format: BinaryFormat,
    pub lines: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct BatchFailure {
    pub line_no: u32,
    pub error: KmError,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct BatchSendResult {
    #[serde(rename = "jobId")]
    pub job_id: String,
    pub total: u32,
    pub succeeded: u32,
    pub failed: Vec<BatchFailure>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct JobRef {
    #[serde(default)]
    pub job_id: String,
}

// ---------------------------------------------------------------------------
// 内部数据模型（不跨 IPC，仅内存使用）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredHeader {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRecord {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub timestamp_type: TimestampType,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<StoredHeader>,
}

impl StoredRecord {
    pub fn header(&self, index: usize) -> Option<Option<&[u8]>> {
        self.headers.get(index).map(|h| h.value.as_deref())
    }

    pub fn raw_bytes(&self) -> usize {
        let mut n = 0usize;
        if let Some(k) = &self.key {
            n += k.len();
        }
        if let Some(v) = &self.value {
            n += v.len();
        }
        for h in &self.headers {
            n += h.key.len();
            if let Some(v) = &h.value {
                n += v.len();
            }
        }
        n
    }
}
