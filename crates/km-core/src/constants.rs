//! 常量集中表（02 §9.1）；禁止在业务代码中散落魔数。

use std::time::Duration;

pub const DEFAULT_FETCH_COUNT: u32 = 100;
pub const MIN_FETCH_COUNT: u32 = 1;
pub const MAX_FETCH_COUNT: u32 = 1000;
pub const MAX_TOPIC_FETCH_TOTAL: u64 = 10_000;
pub const PREVIEW_MAX_BYTES: usize = 2048;
pub const DETAIL_RENDER_LIMIT_DEFAULT: u64 = 1024 * 1024;
pub const DETAIL_RENDER_LIMIT_MAX: u64 = 16 * 1024 * 1024;
pub const DATASET_BUDGET_BYTES: usize = 64 * 1024 * 1024;
pub const FETCH_JOB_TIMEOUT: Duration = Duration::from_secs(15);
pub const ADMIN_OP_TIMEOUT: Duration = Duration::from_secs(15);
pub const BATCH_MAX_LINES: usize = 10_000;
pub const CONCURRENCY_CAP: usize = 16;
pub const PROGRESS_THROTTLE_MS: u64 = 100;
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_SEND_TIMEOUT_MS: u64 = 30_000;
pub const MIN_CONNECT_TIMEOUT_MS: u64 = 1_000;
pub const MAX_CONNECT_TIMEOUT_MS: u64 = 60_000;
pub const MIN_SEND_TIMEOUT_MS: u64 = 1_000;
pub const MAX_SEND_TIMEOUT_MS: u64 = 120_000;
pub const DEFAULT_TIMESTAMP_FORMAT: &str = "yyyy-MM-dd HH:mm:ss.SSS";
pub const KEYRING_SERVICE: &str = "kafka-monitor";
/// 分组刷新整体截止（02 §8.6）
pub const GROUPS_REFRESH_DEADLINE: Duration = Duration::from_secs(15);
/// 新建 Topic 后元数据就绪的短重试上限（W0 04 §6.3）
pub const TOPIC_READY_RETRIES: u32 = 20;
pub const TOPIC_READY_RETRY_INTERVAL: Duration = Duration::from_millis(500);
/// OPT-04 多选导出单次上限（02 v1.3 §8.4）
pub const EXPORT_MAX_RECORDS: u32 = 10_000;
/// OPT-06 文件加载发送单文件上限：16 MiB（02 v1.3 §8.5）
pub const SEND_FILE_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// v1.3 增补⑤ OPT-01：file_load_text 批量导入文本文件上限：4 MiB
pub const TEXT_FILE_MAX_BYTES: u64 = 4 * 1024 * 1024;
