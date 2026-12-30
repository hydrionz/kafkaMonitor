//! 读取窗口规划与排序口径（纯函数，BR-M01/M02/M03/M05；02 §8.3）。

use crate::constants::MAX_TOPIC_FETCH_TOTAL;
use crate::error::{ErrorCode, KmError, KmResult};
use crate::model::{FetchStart, Notice};
use crate::time_util::format_utc_ms;

/// 单个分区的预查询结果（水位 + 按时间戳查询的 offset，由 `km-kafka` 提供）。
#[derive(Debug, Clone)]
pub struct PartitionInput {
    pub partition: i32,
    pub log_start: i64,
    pub log_end: i64,
    pub timestamp_offset: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct WindowPlan {
    pub partition: i32,
    pub log_start: i64,
    pub log_end: i64,
    /// 下界（含）
    pub lower: i64,
    /// 上界（不含）
    pub upper: i64,
    /// 每分区请求条数 N
    pub count: u32,
    /// false = 从 lower 向前读；true = 取 [lower, upper) 内尾部最近 N 条
    pub tail: bool,
    /// 空窗口（无需拉取）
    pub skip: bool,
}

impl WindowPlan {
    pub fn initial_seek(&self) -> i64 {
        if self.tail {
            (self.upper - self.count as i64).max(self.lower)
        } else {
            self.lower
        }
    }
}

#[derive(Debug, Clone)]
pub struct FetchPlan {
    pub windows: Vec<WindowPlan>,
    pub notices: Vec<Notice>,
}

fn mk_notice(code: &str, message: impl Into<String>) -> Notice {
    Notice {
        code: code.to_string(),
        message: message.into(),
    }
}

fn window(partition: i32, log_start: i64, log_end: i64, lower: i64, upper: i64, count: u32, tail: bool) -> WindowPlan {
    let skip = lower >= upper;
    WindowPlan {
        partition,
        log_start,
        log_end,
        lower: if skip { upper } else { lower },
        upper,
        count,
        tail,
        skip,
    }
}

fn empty_window(partition: i32, log_start: i64, log_end: i64, count: u32) -> WindowPlan {
    WindowPlan {
        partition,
        log_start,
        log_end,
        lower: log_end,
        upper: log_end,
        count,
        tail: false,
        skip: true,
    }
}

/// 规划每个目标分区的拉取窗口与提示（02 §8.3 表）。
pub fn plan_fetch(
    start: &FetchStart,
    partition: Option<i32>,
    max_per_partition: u32,
    inputs: &[PartitionInput],
) -> KmResult<FetchPlan> {
    if partition.is_none() {
        let total = inputs.len() as u64 * max_per_partition as u64;
        if total > MAX_TOPIC_FETCH_TOTAL {
            let n = inputs.len().max(1);
            return Err(
                KmError::new(
                    ErrorCode::TooManyMessagesRequested,
                    format!("分区数 × 条数 = {total}，超过 10,000 上限"),
                )
                .field("maxPerPartition")
                .hint(format!(
                    "请调小条数（当前分区数 {n}，每分区最多 {} 条）",
                    MAX_TOPIC_FETCH_TOTAL / n as u64
                )),
            );
        }
    }

    let mut notices: Vec<Notice> = Vec::new();
    let mut windows: Vec<WindowPlan> = Vec::new();
    let count = max_per_partition;

    for input in inputs {
        let p = input.partition;
        let ls = input.log_start;
        let le = input.log_end;

        match start {
            FetchStart::Oldest => {
                if le == ls {
                    notices.push(mk_notice(
                        "EMPTY_PARTITION",
                        format!("分区 {p} 当前为空（logStart = logEnd = {ls}）"),
                    ));
                    windows.push(empty_window(p, ls, le, count));
                } else {
                    windows.push(window(p, ls, le, ls, le, count, false));
                }
            }
            FetchStart::Newest => {
                if le == ls {
                    notices.push(mk_notice(
                        "EMPTY_PARTITION",
                        format!("分区 {p} 当前为空（logStart = logEnd = {ls}）"),
                    ));
                    windows.push(WindowPlan {
                        tail: true,
                        ..empty_window(p, ls, le, count)
                    });
                } else {
                    windows.push(window(p, ls, le, ls, le, count, true));
                }
            }
            FetchStart::FromOffset { offset } => {
                let off: i64 = offset.parse().map_err(|_| {
                    KmError::invalid_input("Offset 必须为非负整数").field("offset")
                })?;
                if le == ls {
                    notices.push(mk_notice(
                        "EMPTY_PARTITION",
                        format!("分区 {p} 当前为空（logStart = logEnd = {ls}）"),
                    ));
                }
                if off < ls {
                    notices.push(mk_notice(
                        "OFFSET_CLAMPED",
                        format!(
                            "请求的 offset {off} 小于分区 {p} 起始 offset {ls}，已自动从 {ls} 开始（EX-09）"
                        ),
                    ));
                    windows.push(window(p, ls, le, ls, le, count, false));
                } else if off >= le {
                    notices.push(mk_notice(
                        "OFFSET_OUT_OF_RANGE",
                        format!(
                            "分区 {p} 当前 offset 范围 [{ls}, {le})，请求的 offset {off} 无消息（EX-09）"
                        ),
                    ));
                    windows.push(empty_window(p, ls, le, count));
                } else {
                    windows.push(window(p, ls, le, off, le, count, false));
                }
            }
            FetchStart::FromTimestamp { timestamp_ms } => {
                let ts = format_utc_ms(*timestamp_ms);
                let lower = input.timestamp_offset.map(|o| o.max(ls));
                match lower {
                    Some(lower) if lower < le => {
                        windows.push(window(p, ls, le, lower, le, count, false));
                    }
                    _ => {
                        notices.push(mk_notice(
                            "NO_MESSAGES_AFTER",
                            format!("分区 {p} 该时间之后没有消息（{ts} 起，EX-10）"),
                        ));
                        windows.push(empty_window(p, ls, le, count));
                    }
                }
            }
            FetchStart::ToTimestamp { timestamp_ms } => {
                let ts = format_utc_ms(*timestamp_ms);
                let eprime = match input.timestamp_offset {
                    Some(o) => o.min(le),
                    None => le,
                };
                if eprime <= ls {
                    notices.push(mk_notice(
                        "NO_MESSAGES_BEFORE",
                        format!("分区 {p} 该时间之前没有消息（截止 {ts}，不含，EX-10）"),
                    ));
                    windows.push(WindowPlan {
                        tail: true,
                        ..empty_window(p, ls, le, count)
                    });
                } else {
                    windows.push(window(p, ls, le, ls, eprime, count, true));
                }
            }
        }
    }

    Ok(FetchPlan { windows, notices })
}

/// 排序键（BR-M03）：分区级按 offset；主题级按 (timestampMs, partition, offset)。
pub fn sort_key(single_partition: bool, partition: i32, offset: i64, timestamp_ms: i64) -> (i64, i32, i64) {
    if single_partition {
        (offset, 0, 0)
    } else {
        (timestamp_ms, partition, offset)
    }
}

/// 实际返回少于请求（已到末尾/存在空洞）的信息提示（BR-M05）。
pub fn actual_less_notice(partition: i32, actual: usize, requested: u32) -> Notice {
    mk_notice(
        "ACTUAL_LESS_THAN_REQUESTED",
        format!(
            "分区 {partition} 实际返回 {actual} 条（每分区最多 {requested} 条；已到分区末尾或存在空洞，BR-M05）"
        ),
    )
}

/// 内存预算命中提示（BR-M01/EX-26）。
pub fn memory_budget_notice() -> Notice {
    mk_notice(
        "MEMORY_BUDGET_HIT",
        "已到内存预算上限（64 MiB），已停止拉取；请减少条数或缩小时间 / offset 范围（EX-26）",
    )
}
