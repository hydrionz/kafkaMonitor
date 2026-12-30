//! 消息拉取（02 §8.3）：本 job 专属 `BaseConsumer`，临时 `group.id = km-fetch-<uuid>`，
//! 仅 `assign + seek`、不订阅、不加入消费组协调、不提交位点——对用户消费组零副作用。

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use km_core::constants::{
    ADMIN_OP_TIMEOUT, DATASET_BUDGET_BYTES, FETCH_JOB_TIMEOUT, PROGRESS_THROTTLE_MS,
};
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    FetchStart, HeaderPreview, Notice, RecordRow, StoredHeader, StoredRecord, TimestampType,
};
use km_core::rules::content_type::preview_field;
use km_core::rules::fetch_plan::{
    actual_less_notice, memory_budget_notice, plan_fetch, sort_key, PartitionInput, WindowPlan,
};
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Headers, Message, Timestamp};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use tokio_util::sync::CancellationToken;

use crate::config_map::build_client_config;
use crate::error_map::Stage;
use crate::session::ClusterSession;
use crate::watermarks::fetch_watermarks_batch;

pub struct FetchOutcome {
    pub stored: Vec<StoredRecord>,
    pub rows: Vec<RecordRow>,
    pub notices: Vec<Notice>,
    pub memory_budget_hit: bool,
}

struct PartState {
    window: WindowPlan,
    /// 尾部模式当前已读窗口的左界（左移重读时递减）
    current_left: i64,
    forward: Vec<StoredRecord>,
    /// 尾部模式：按 offset 去重并天然有序
    tail: BTreeMap<i64, StoredRecord>,
    done: bool,
}

impl PartState {
    fn count(&self) -> usize {
        if self.window.tail {
            self.tail.len()
        } else {
            self.forward.len()
        }
    }
}

fn topic_not_found_err(topic: &str) -> KmError {
    KmError::new(
        ErrorCode::TopicNotFound,
        format!("Topic「{topic}」不存在或已被删除"),
    )
    .field("topic")
    .hint("请刷新 Topic 列表后重试（EX-08）")
}

fn stored_from_msg(msg: &rdkafka::message::BorrowedMessage<'_>) -> StoredRecord {
    let (timestamp_ms, timestamp_type) = match msg.timestamp() {
        Timestamp::CreateTime(t) => (t, TimestampType::Create),
        Timestamp::LogAppendTime(t) => (t, TimestampType::Append),
        Timestamp::NotAvailable => (0, TimestampType::Unknown),
    };
    let headers = match msg.headers() {
        Some(hs) => {
            let mut v = Vec::with_capacity(hs.count());
            for i in 0..hs.count() {
                let h = hs.get(i);
                v.push(StoredHeader {
                    key: h.key.to_string(),
                    value: h.value.map(|b| b.to_vec()),
                });
            }
            v
        }
        None => Vec::new(),
    };
    StoredRecord {
        partition: msg.partition(),
        offset: msg.offset(),
        timestamp_ms,
        timestamp_type,
        key: msg.key().map(|k| k.to_vec()),
        value: msg.payload().map(|v| v.to_vec()),
        headers,
    }
}

/// 窗口读完（到达 upper 或日志末尾）：前向直接结束；尾部按需左移窗口重读，直到收满 N 或到 lower。
fn on_window_exhausted(
    st: &mut PartState,
    consumer: &BaseConsumer,
    topic: &str,
    session: &ClusterSession,
) -> KmResult<()> {
    if st.done {
        return Ok(());
    }
    if !st.window.tail {
        st.done = true;
        return Ok(());
    }
    let want = st.window.count as usize;
    if st.tail.len() >= want || st.current_left <= st.window.lower {
        st.done = true;
        return Ok(());
    }
    let deficit = (want - st.tail.len()) as i64;
    let new_left = (st.current_left - deficit).max(st.window.lower);
    if new_left >= st.current_left {
        st.done = true;
        return Ok(());
    }
    st.current_left = new_left;
    consumer
        .seek(
            topic,
            st.window.partition,
            Offset::Offset(new_left),
            Duration::from_secs(5),
        )
        .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
    Ok(())
}

pub fn fetch_messages(
    session: &ClusterSession,
    topic: &str,
    partition: Option<i32>,
    start: FetchStart,
    max_per_partition: u32,
    cancel: &CancellationToken,
    mut on_progress: impl FnMut(u64, u64),
) -> KmResult<FetchOutcome> {
    let timeout = ADMIN_OP_TIMEOUT;

    // 1. 目标分区（metadata；不存在 → topic_not_found）
    let md = session
        .client()
        .fetch_metadata(Some(topic), timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
    let tmeta = md
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| topic_not_found_err(topic))?;
    if let Some(resp_err) = tmeta.error() {
        let code: RDKafkaErrorCode = resp_err.into();
        return Err(
            if matches!(
                code,
                RDKafkaErrorCode::UnknownTopic | RDKafkaErrorCode::UnknownTopicOrPartition
            ) {
                topic_not_found_err(topic)
            } else {
                session.map_code_err(code, Stage::Fetch)
            },
        );
    }
    let partitions: Vec<i32> = match partition {
        Some(p) => {
            if !tmeta.partitions().iter().any(|mp| mp.id() == p) {
                return Err(KmError::invalid_input(format!("分区号 {p} 无效"))
                    .field("partition")
                    .hint(format!(
                        "请选择 Topic「{topic}」的有效分区（0–{}）",
                        tmeta.partitions().len().saturating_sub(1)
                    )));
            }
            vec![p]
        }
        None => {
            let mut v: Vec<i32> = tmeta.partitions().iter().map(|p| p.id()).collect();
            v.sort_unstable();
            v
        }
    };
    if partitions.is_empty() {
        return Ok(FetchOutcome {
            stored: Vec::new(),
            rows: Vec::new(),
            notices: Vec::new(),
            memory_budget_hit: false,
        });
    }

    // 2. 每分区水位
    let targets: Vec<(String, i32)> = partitions
        .iter()
        .map(|p| (topic.to_string(), *p))
        .collect();
    let wms = fetch_watermarks_batch(session.client(), &targets, timeout);
    let mut inputs: Vec<PartitionInput> = Vec::with_capacity(partitions.len());
    for (i, p) in partitions.iter().enumerate() {
        let (ls, le) = match &wms[i] {
            Ok(w) => *w,
            Err(e) => return Err(session.map_kafka_err(e, Stage::Fetch)),
        };
        inputs.push(PartitionInput {
            partition: *p,
            log_start: ls,
            log_end: le,
            timestamp_offset: None,
        });
    }

    // 3. 本 job 专属 BaseConsumer（临时 group.id，不订阅、不提交）
    let group_id = format!("km-fetch-{}", uuid::Uuid::new_v4());
    let mut cfg = build_client_config(
        &session.config,
        &session.secrets,
        session.timeouts.connect_timeout_ms,
    );
    cfg.set("group.id", &group_id)
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "earliest")
        .set("fetch.wait.max.ms", "100");
    let consumer: BaseConsumer = BaseConsumer::from_config(&cfg)
        .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;

    // 4. 时间戳起点：offsets_for_times 预查询
    if let FetchStart::FromTimestamp { timestamp_ms } | FetchStart::ToTimestamp { timestamp_ms } =
        &start
    {
        let mut ts_tpl = TopicPartitionList::new();
        for input in &inputs {
            ts_tpl
                .add_partition_offset(topic, input.partition, Offset::Offset(*timestamp_ms))
                .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
        }
        let found = consumer
            .offsets_for_times(ts_tpl, timeout)
            .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
        for elem in found.elements() {
            let p = elem.partition();
            let per_partition_err = elem.error().is_err();
            let val = match elem.offset() {
                Offset::Offset(o) if o >= 0 && !per_partition_err => Some(o),
                _ => None,
            };
            if let Some(input) = inputs.iter_mut().find(|x| x.partition == p) {
                input.timestamp_offset = val;
            }
        }
    }

    // 5. 规划（km-core 纯函数；含主题级 10,000 上限与各类提示）
    let plan = plan_fetch(&start, partition, max_per_partition, &inputs)?;
    let mut notices: Vec<Notice> = plan.notices;

    // 6. assign + seek
    let mut states: Vec<PartState> = Vec::with_capacity(plan.windows.len());
    let mut assign_tpl = TopicPartitionList::new();
    let mut assign_count = 0usize;
    for w in plan.windows {
        let seek = w.initial_seek();
        let skip = w.skip;
        if !skip {
            assign_tpl
                .add_partition_offset(topic, w.partition, Offset::Offset(seek))
                .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
            assign_count += 1;
        }
        let current_left = if w.tail { seek } else { w.lower };
        states.push(PartState {
            window: w,
            current_left,
            forward: Vec::new(),
            tail: BTreeMap::new(),
            done: skip,
        });
    }
    if assign_count > 0 {
        consumer
            .assign(&assign_tpl)
            .map_err(|e| session.map_kafka_err(&e, Stage::Fetch))?;
    }

    // 7. 拉取循环
    let deadline = Instant::now() + FETCH_JOB_TIMEOUT;
    let total_expected: u64 = states
        .iter()
        .filter(|s| !s.window.skip)
        .map(|s| s.window.count as u64)
        .sum();
    if total_expected > 0 {
        on_progress(0, total_expected);
    }
    let mut payload_bytes: usize = 0;
    let mut budget_hit = false;
    let mut last_progress = Instant::now();

    'outer: loop {
        if cancel.is_cancelled() {
            return Err(KmError::new(ErrorCode::Cancelled, "已取消拉取")
                .hint("已保留上一次成功加载的结果（BR-M10）")
                .retryable());
        }
        if states.iter().all(|s| s.done) {
            break;
        }
        if Instant::now() >= deadline {
            return Err(KmError::new(ErrorCode::FetchTimeout, "拉取超时（15s）")
                .hint("已保留上一次成功加载的结果，可重试（EX-12）")
                .retryable());
        }
        match consumer.poll(Duration::from_millis(100)) {
            None => {}
            Some(Err(KafkaError::PartitionEOF(p))) => {
                if let Some(st) = states.iter_mut().find(|s| s.window.partition == p) {
                    if !st.done && !st.window.skip && st.window.upper >= st.window.log_end {
                        on_window_exhausted(st, &consumer, topic, session)?;
                    }
                }
            }
            Some(Err(e)) => return Err(session.map_kafka_err(&e, Stage::Fetch)),
            Some(Ok(msg)) => {
                let p = msg.partition();
                let off = msg.offset();
                let pos = states.iter().position(|s| s.window.partition == p);
                let Some(idx) = pos else { continue };
                {
                    let st = &states[idx];
                    if st.done || st.window.skip || off >= st.window.upper {
                        if !st.done && !st.window.skip && off >= st.window.upper {
                            let st = &mut states[idx];
                            on_window_exhausted(st, &consumer, topic, session)?;
                        }
                        continue;
                    }
                }
                let rec = stored_from_msg(&msg);
                let rec_size = rec.raw_bytes();
                // 内存预算（BR-M01 / EX-26）：单条超预算但缓冲区为空仍接收
                if payload_bytes > 0 && payload_bytes + rec_size > DATASET_BUDGET_BYTES {
                    budget_hit = true;
                    break 'outer;
                }
                let st = &mut states[idx];
                if st.window.tail {
                    if st.tail.contains_key(&off) {
                        continue; // 左移重读去重
                    }
                    st.tail.insert(off, rec);
                    payload_bytes += rec_size;
                    if st.tail.len() >= st.window.count as usize {
                        st.done = true;
                    }
                } else {
                    if st.forward.len() >= st.window.count as usize {
                        st.done = true;
                        continue;
                    }
                    st.forward.push(rec);
                    payload_bytes += rec_size;
                    if st.forward.len() >= st.window.count as usize {
                        st.done = true;
                    }
                }
            }
        }
        if last_progress.elapsed() >= Duration::from_millis(PROGRESS_THROTTLE_MS) {
            let done: u64 = states
                .iter()
                .map(|s| s.count().min(s.window.count as usize) as u64)
                .sum();
            on_progress(done, total_expected);
            last_progress = Instant::now();
        }
    }

    // 8. 汇总、提示、排序、构建预览行
    let mut all: Vec<StoredRecord> = Vec::new();
    for st in states {
        let recs: Vec<StoredRecord> = if st.window.tail {
            let want = st.window.count as usize;
            let mut v: Vec<StoredRecord> = st.tail.into_values().collect();
            if v.len() > want {
                let skip_n = v.len() - want;
                v.drain(0..skip_n);
            }
            v
        } else {
            st.forward
        };
        if !st.window.skip && !budget_hit && recs.len() < st.window.count as usize {
            notices.push(actual_less_notice(
                st.window.partition,
                recs.len(),
                st.window.count,
            ));
        }
        all.extend(recs);
    }
    if budget_hit {
        notices.push(memory_budget_notice());
    }
    let single = partition.is_some();
    all.sort_by_key(|r| sort_key(single, r.partition, r.offset, r.timestamp_ms));
    let rows: Vec<RecordRow> = all
        .iter()
        .enumerate()
        .map(|(i, r)| RecordRow {
            index: i,
            partition: r.partition,
            offset: r.offset.to_string(),
            timestamp_ms: r.timestamp_ms,
            timestamp_type: r.timestamp_type,
            key: preview_field(r.key.as_deref()),
            value: preview_field(r.value.as_deref()),
            headers: r
                .headers
                .iter()
                .map(|h| HeaderPreview {
                    key: h.key.clone(),
                    value: preview_field(h.value.as_deref()),
                })
                .collect(),
        })
        .collect();

    if total_expected > 0 {
        on_progress(all.len() as u64, total_expected);
    }
    drop(consumer);
    Ok(FetchOutcome {
        stored: all,
        rows,
        notices,
        memory_budget_hit: budget_hit,
    })
}
