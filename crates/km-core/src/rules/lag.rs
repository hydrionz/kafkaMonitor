//! lag 计算（BR-G01~G05；02 §8.6）。

use crate::model::GroupOffsetStatus;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LagOutcome {
    pub status: GroupOffsetStatus,
    pub lag: Option<i64>,
}

pub fn classify_offset(committed: Option<i64>, log_start: i64, log_end: i64) -> LagOutcome {
    match committed {
        None => LagOutcome {
            status: GroupOffsetStatus::NoCommit,
            lag: None,
        },
        Some(c) if c < log_start => LagOutcome {
            status: GroupOffsetStatus::Expired,
            lag: None,
        },
        Some(c) if c > log_end => LagOutcome {
            status: GroupOffsetStatus::Anomaly,
            lag: None,
        },
        Some(c) => LagOutcome {
            status: GroupOffsetStatus::Ok,
            lag: Some(log_end - c),
        },
    }
}

/// 汇总：totalLag 只累加 ok 行；partitionsWithoutCommit 统计 no_commit。
pub fn summarize(outcomes: &[LagOutcome]) -> (i64, usize) {
    let mut total = 0i64;
    let mut no_commit = 0usize;
    for o in outcomes {
        if o.status == GroupOffsetStatus::Ok {
            total += o.lag.unwrap_or(0);
        } else if o.status == GroupOffsetStatus::NoCommit {
            no_commit += 1;
        }
    }
    (total, no_commit)
}
