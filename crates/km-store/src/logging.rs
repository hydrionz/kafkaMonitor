//! 日志初始化（PLAT-05 / 02 §9.5）：按天滚动，保留由 appender 策略管理；
//! 代码不记录凭据与消息内容（脱敏由调用约定 + km_core::redact 保证）。

use std::path::Path;

use km_core::model::LogLevel;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::fmt::format::FmtSpan;

/// 日志后台写线程守卫：需随应用状态存活到进程退出。
pub type LogGuard = WorkerGuard;

pub fn init(log_dir: &Path, level: LogLevel) -> Option<WorkerGuard> {
    let _ = std::fs::create_dir_all(log_dir);
    let appender = tracing_appender::rolling::daily(log_dir, "kafka-monitor.log");
    let (writer, guard) = tracing_appender::non_blocking(appender);
    let max_level = match level {
        LogLevel::Debug => tracing::Level::DEBUG,
        LogLevel::Info => tracing::Level::INFO,
    };
    let _ = tracing_subscriber::fmt()
        .with_writer(writer)
        .with_ansi(false)
        .with_max_level(max_level)
        .with_span_events(FmtSpan::NONE)
        .try_init();
    Some(guard)
}
