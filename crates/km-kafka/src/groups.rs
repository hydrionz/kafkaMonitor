//! 消费组与 lag（02 §8.6，W0 R5 已实测路径，不引入 kafka-protocol）：
//! - describe：`Consumer::fetch_group_list(Some(gid) / None)`（state / protocolType / members / assignment bytes）
//! - offsets：临时消费者（`group.id = 目标组`，不 subscribe、不 commit）`committed_offsets(tpl)`（Offset::Invalid → 无提交）
//! - 水位 / lag：`fetch_watermarks` → `(low=logStart, high=logEnd)`，lag = high − committed（`km-core::rules::lag`）

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use km_core::constants::{ADMIN_OP_TIMEOUT, CONCURRENCY_CAP, GROUPS_REFRESH_DEADLINE};
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    GroupAssignment, GroupDetail, GroupMember, GroupOffsetRow, GroupSummary, Notice,
};
use km_core::rules::lag::{classify_offset, summarize, LagOutcome};
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::groups::GroupInfo;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::config_map::build_client_config;
use crate::error_map::Stage;
use crate::session::ClusterSession;
use crate::watermarks::fetch_watermarks_batch;

type PartitionIndex = BTreeMap<String, Vec<i32>>;
type CommittedEntry = (String, i32, Option<i64>);

fn partition_index(session: &ClusterSession, timeout: Duration) -> KmResult<PartitionIndex> {
    let md = session
        .client()
        .fetch_metadata(None, timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let mut index: PartitionIndex = BTreeMap::new();
    for t in md.topics() {
        let mut parts: Vec<i32> = t.partitions().iter().map(|p| p.id()).collect();
        parts.sort_unstable();
        index.insert(t.name().to_string(), parts);
    }
    Ok(index)
}

fn all_partitions_tpl(index: &PartitionIndex) -> TopicPartitionList {
    let mut tpl = TopicPartitionList::new();
    for (topic, parts) in index {
        for p in parts {
            tpl.add_partition(topic, *p);
        }
    }
    tpl
}

fn new_group_consumer(session: &ClusterSession, group_id: &str) -> KmResult<BaseConsumer> {
    let mut cfg = build_client_config(
        &session.config,
        &session.secrets,
        session.timeouts.connect_timeout_ms,
    );
    cfg.set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    BaseConsumer::from_config(&cfg).map_err(|e| session.map_kafka_err(&e, Stage::Group))
}

fn committed_offsets_for_group(
    session: &ClusterSession,
    group_id: &str,
    index: &PartitionIndex,
    timeout: Duration,
) -> KmResult<Vec<CommittedEntry>> {
    let consumer = new_group_consumer(session, group_id)?;
    let tpl = all_partitions_tpl(index);
    if tpl.count() == 0 {
        return Ok(Vec::new());
    }
    let out = consumer
        .committed_offsets(tpl, timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Group))?;
    let mut entries = Vec::with_capacity(out.count());
    for e in out.elements() {
        let offset = match e.offset() {
            Offset::Offset(o) if o >= 0 => Some(o),
            _ => None,
        };
        entries.push((e.topic().to_string(), e.partition(), offset));
    }
    drop(consumer);
    Ok(entries)
}

// ---------------------------------------------------------------------------
// 成员分配解析（ConsumerProtocolAssignment：version(i16) + [(topic, partitions[i32])] + userdata）
// ---------------------------------------------------------------------------

struct ByteReader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> ByteReader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.pos.checked_add(n)? > self.b.len() {
            return None;
        }
        let s = &self.b[self.pos..self.pos + n];
        self.pos += n;
        Some(s)
    }

    fn i16(&mut self) -> Option<i16> {
        let b = self.take(2)?;
        Some(i16::from_be_bytes([b[0], b[1]]))
    }

    fn i32(&mut self) -> Option<i32> {
        let b = self.take(4)?;
        Some(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
}

fn parse_assignment(bytes: &[u8]) -> Option<Vec<GroupAssignment>> {
    let mut r = ByteReader { b: bytes, pos: 0 };
    let _version = r.i16()?;
    let topic_count = r.i32()?;
    if !(0..=100_000).contains(&topic_count) {
        return None;
    }
    let mut out: Vec<GroupAssignment> = Vec::with_capacity(topic_count as usize);
    for _ in 0..topic_count {
        let tlen = r.i16()?;
        if tlen < 0 {
            return None;
        }
        let tb = r.take(tlen as usize)?;
        let topic = String::from_utf8_lossy(tb).to_string();
        let pcount = r.i32()?;
        if !(0..=1_000_000).contains(&pcount) {
            return None;
        }
        let mut parts: Vec<i32> = Vec::with_capacity(pcount as usize);
        for _ in 0..pcount {
            parts.push(r.i32()?);
        }
        parts.sort_unstable();
        out.push(GroupAssignment { topic, partitions: parts });
    }
    out.sort_by(|a, b| a.topic.cmp(&b.topic));
    Some(out)
}

fn members_of(g: &GroupInfo, notices: &mut Vec<Notice>) -> (Vec<GroupMember>, BTreeSet<String>) {
    let mut members = Vec::new();
    let mut assigned: BTreeSet<String> = BTreeSet::new();
    let mut unparsed = false;
    for m in g.members() {
        let assignments: Vec<GroupAssignment> = match m.assignment() {
            Some(bytes) if !bytes.is_empty() => match parse_assignment(bytes) {
                Some(list) => {
                    for a in &list {
                        assigned.insert(a.topic.clone());
                    }
                    list
                }
                None => {
                    unparsed = true;
                    Vec::new()
                }
            },
            _ => Vec::new(),
        };
        members.push(GroupMember {
            member_id: m.id().to_string(),
            client_id: m.client_id().to_string(),
            host: m.client_host().to_string(),
            assignments,
        });
    }
    if unparsed {
        notices.push(Notice {
            code: "ASSIGNMENT_UNPARSED".to_string(),
            message: "部分成员的分配信息无法解析，已显示为空（不影响位点与 lag）".to_string(),
        });
    }
    (members, assigned)
}

// ---------------------------------------------------------------------------
// groups_list
// ---------------------------------------------------------------------------

pub fn list_groups(session: &ClusterSession) -> KmResult<Vec<GroupSummary>> {
    let timeout = ADMIN_OP_TIMEOUT;
    let started = Instant::now();
    let group_list = session
        .client()
        .fetch_group_list(None, timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Group))?;

    // (group_id, state, protocolType, memberCount, assignedTopics)
    let mut infos: Vec<(String, String, String, usize, BTreeSet<String>)> = Vec::new();
    for g in group_list.groups() {
        let mut notices = Vec::new();
        let (_members, assigned) = members_of(g, &mut notices);
        infos.push((
            g.name().to_string(),
            g.state().to_string(),
            g.protocol_type().to_string(),
            g.members().len(),
            assigned,
        ));
    }
    if infos.is_empty() {
        return Ok(Vec::new());
    }
    let index = partition_index(session, timeout)?;

    // 2. 并发（≤16）查询每个 group 的已提交位点；整次刷新 15s 截止
    let results: Vec<Mutex<Option<KmResult<Vec<CommittedEntry>>>>> =
        (0..infos.len()).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let run = || loop {
        let i = next.fetch_add(1, Ordering::SeqCst);
        if i >= infos.len() {
            break;
        }
        let r = if started.elapsed() >= GROUPS_REFRESH_DEADLINE {
            Err(KmError::new(ErrorCode::BrokerUnavailable, "消费组刷新超时（15s），已返回部分结果")
                .retryable()
                .hint("请稍后刷新重试"))
        } else {
            committed_offsets_for_group(session, &infos[i].0, &index, timeout)
        };
        if let Ok(mut slot) = results[i].lock() {
            *slot = Some(r);
        }
    };
    let workers = CONCURRENCY_CAP.min(infos.len()).max(1);
    if workers <= 1 {
        run();
    } else {
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(run);
            }
        });
    }
    let fetched: Vec<KmResult<Vec<CommittedEntry>>> = results
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .ok()
                .and_then(|v| v)
                .unwrap_or_else(|| Err(KmError::unknown("消费组位点查询未执行").retryable()))
        })
        .collect();

    // 3. 所有 group 已提交分区的 distinct 集合 → 一次性取水位（共享缓存）
    let mut all_targets: BTreeSet<(String, i32)> = BTreeSet::new();
    for r in &fetched {
        if let Ok(entries) = r {
            for (t, p, off) in entries {
                if off.is_some() && index.contains_key(t) {
                    all_targets.insert((t.clone(), *p));
                }
            }
        }
    }
    let target_list: Vec<(String, i32)> = all_targets.into_iter().collect();
    let wms = fetch_watermarks_batch(session.client(), &target_list, timeout);
    let mut wm_map: BTreeMap<(String, i32), Result<(i64, i64), KmError>> = BTreeMap::new();
    for (i, r) in wms.into_iter().enumerate() {
        wm_map.insert(
            target_list[i].clone(),
            r.map_err(|e| session.map_kafka_err(&e, Stage::Group)),
        );
    }

    // 4. 汇总
    let mut out: Vec<GroupSummary> = Vec::with_capacity(infos.len());
    for (i, (gid, state, ptype, member_count, assigned)) in infos.iter().enumerate() {
        match &fetched[i] {
            Err(_) => {
                // 单组补充查询失败：lagKnown=false、state='Unknown'，继续其余组
                out.push(GroupSummary {
                    group_id: gid.clone(),
                    state: "Unknown".to_string(),
                    protocol_type: ptype.clone(),
                    member_count: *member_count,
                    total_lag: None,
                    lag_known: false,
                    partitions_without_commit: 0,
                });
            }
            Ok(entries) => {
                let mut committed: BTreeMap<(String, i32), i64> = BTreeMap::new();
                let mut committed_topics: BTreeSet<String> = BTreeSet::new();
                for (t, p, off) in entries {
                    if let Some(o) = off {
                        if index.contains_key(t) {
                            committed_topics.insert(t.clone());
                            committed.insert((t.clone(), *p), *o);
                        }
                    }
                }
                let mut scope_topics: BTreeSet<String> = assigned.clone();
                scope_topics.extend(committed_topics);
                let mut scope_partition_count = 0usize;
                for t in &scope_topics {
                    if let Some(parts) = index.get(t) {
                        scope_partition_count += parts.len();
                    }
                }
                let partitions_without_commit =
                    scope_partition_count.saturating_sub(committed.len());
                let mut lag_known = true;
                let mut outcomes: Vec<LagOutcome> = Vec::with_capacity(committed.len());
                for ((t, p), c) in &committed {
                    match wm_map.get(&(t.clone(), *p)) {
                        Some(Ok((ls, le))) => outcomes.push(classify_offset(Some(*c), *ls, *le)),
                        _ => lag_known = false,
                    }
                }
                let (total, _) = summarize(&outcomes);
                out.push(GroupSummary {
                    group_id: gid.clone(),
                    state: state.clone(),
                    protocol_type: ptype.clone(),
                    member_count: *member_count,
                    total_lag: if lag_known {
                        Some(total.to_string())
                    } else {
                        None
                    },
                    lag_known,
                    partitions_without_commit,
                });
            }
        }
    }
    out.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    Ok(out)
}

// ---------------------------------------------------------------------------
// group_detail
// ---------------------------------------------------------------------------

pub fn group_detail(session: &ClusterSession, group_id: &str) -> KmResult<GroupDetail> {
    let timeout = ADMIN_OP_TIMEOUT;
    let fetched = session
        .client()
        .fetch_group_list(Some(group_id), timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Group))?;
    let g = fetched
        .groups()
        .iter()
        .find(|g| g.name() == group_id)
        .ok_or_else(|| {
            KmError::unknown(format!("消费组「{group_id}」不存在或已被删除"))
                .hint("请刷新消费组列表后重试")
        })?;
    let state = g.state().to_string();
    let protocol_type = g.protocol_type().to_string();
    let mut notices: Vec<Notice> = Vec::new();
    let (members, assigned_topics) = members_of(g, &mut notices);

    let index = partition_index(session, timeout)?;
    let entries = committed_offsets_for_group(session, group_id, &index, timeout)?;

    // 分区全集 = （committed 涉及 topic ∪ 成员 assignment 涉及 topic）各自的全部分区
    let mut committed: BTreeMap<(String, i32), i64> = BTreeMap::new();
    let mut scope_topics: BTreeSet<String> = assigned_topics;
    for (t, p, off) in entries {
        if let Some(o) = off {
            if index.contains_key(&t) {
                scope_topics.insert(t.clone());
                committed.insert((t, p), o);
            }
        }
    }
    let mut scope_partitions: Vec<(String, i32)> = Vec::new();
    for t in &scope_topics {
        if let Some(parts) = index.get(t) {
            for p in parts {
                scope_partitions.push((t.clone(), *p));
            }
        }
    }
    let wms = fetch_watermarks_batch(session.client(), &scope_partitions, timeout);
    let mut wm_map: BTreeMap<(String, i32), (i64, i64)> = BTreeMap::new();
    for (i, r) in wms.into_iter().enumerate() {
        let w = r.map_err(|e| session.map_kafka_err(&e, Stage::Group))?;
        wm_map.insert(scope_partitions[i].clone(), w);
    }

    let mut rows: Vec<GroupOffsetRow> = Vec::with_capacity(scope_partitions.len());
    let mut outcomes: Vec<LagOutcome> = Vec::with_capacity(scope_partitions.len());
    for (t, p) in &scope_partitions {
        let key = (t.clone(), *p);
        let c = committed.get(&key).copied();
        let (ls, le) = wm_map.get(&key).copied().unwrap_or((0, 0));
        let outcome = classify_offset(c, ls, le);
        let status = outcome.status;
        let lag = outcome.lag;
        outcomes.push(outcome);
        rows.push(GroupOffsetRow {
            topic: t.clone(),
            partition: *p,
            committed_offset: c.map(|v| v.to_string()),
            log_start: ls.to_string(),
            log_end: le.to_string(),
            lag: lag.map(|v| v.to_string()),
            status,
        });
    }
    let (total_lag, no_commit) = summarize(&outcomes);
    let member_count = members.len();
    if state.eq_ignore_ascii_case("PreparingRebalance") {
        notices.push(Notice {
            code: "PREPARING_REBALANCE".to_string(),
            message: "消费组正在重平衡（PreparingRebalance），数据可能不完整，建议稍后刷新（EX-20）"
                .to_string(),
        });
    }
    if member_count == 0 {
        notices.push(Notice {
            code: "NO_MEMBERS".to_string(),
            message: "当前没有活跃成员（NO_MEMBERS）；已提交位点照常展示（BR-G04）".to_string(),
        });
    }
    if no_commit > 0 {
        notices.push(Notice {
            code: "PARTITIONS_WITHOUT_COMMIT".to_string(),
            message: format!(
                "{no_commit} 个分区无已提交 offset（PARTITIONS_WITHOUT_COMMIT），不计入总 lag（BR-G02）"
            ),
        });
    }
    let summary = GroupSummary {
        group_id: group_id.to_string(),
        state,
        protocol_type,
        member_count,
        total_lag: Some(total_lag.to_string()),
        lag_known: true,
        partitions_without_commit: no_commit,
    };
    Ok(GroupDetail {
        summary,
        offsets: rows,
        members,
        notices,
    })
}
