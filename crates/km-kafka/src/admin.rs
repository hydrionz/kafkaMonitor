//! 元数据浏览与 Topic 管理（02 §8.1 / §8.2）。
//! 同步查询（metadata / 水位）在 `spawn_blocking` 中调用；Async Admin 调用（DescribeConfigs / CreateTopics）直接 await。

use std::time::Duration;

use km_core::constants::{ADMIN_OP_TIMEOUT, TOPIC_READY_RETRIES, TOPIC_READY_RETRY_INTERVAL};
use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{
    BrokerInfo, CreateTopicRequest, PartitionInfo, TopicConfigItem, TopicProperties, TopicSummary,
};
use rdkafka::admin::{ConfigSource, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::metadata::{Metadata, MetadataTopic};

use crate::error_map::Stage;
use crate::session::ClusterSession;
use crate::watermarks::fetch_watermarks_batch;

fn topic_not_found(topic: &str) -> KmError {
    KmError::new(
        ErrorCode::TopicNotFound,
        format!("Topic「{topic}」不存在或已被删除"),
    )
    .field("topic")
    .hint("请刷新 Topic 列表后重试（EX-08）")
}

fn topic_meta<'a>(
    md: &'a Metadata,
    session: &ClusterSession,
    topic: &str,
) -> KmResult<&'a MetadataTopic> {
    let t = md
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .ok_or_else(|| topic_not_found(topic))?;
    if let Some(resp_err) = t.error() {
        let code: RDKafkaErrorCode = resp_err.into();
        return Err(match code {
            RDKafkaErrorCode::UnknownTopic | RDKafkaErrorCode::UnknownTopicOrPartition => {
                topic_not_found(topic)
            }
            other => session.map_code_err(other, Stage::Admin),
        });
    }
    Ok(t)
}

/// `cluster_brokers`（BROWSE-02）：rack 在 rdkafka 0.40 的 MetadataBroker 未暴露 → null（BR-B04：可得时展示）。
pub fn list_brokers(session: &ClusterSession, timeout: Duration) -> KmResult<Vec<BrokerInfo>> {
    let md = session
        .client()
        .fetch_metadata(None, timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let mut out: Vec<BrokerInfo> = md
        .brokers()
        .iter()
        .map(|b| BrokerInfo {
            id: b.id(),
            host: b.host().to_string(),
            port: b.port(),
            rack: None,
        })
        .collect();
    out.sort_by_key(|b| b.id);
    Ok(out)
}

/// `topics_list`（BROWSE-04）：内部 Topic 排在末尾，其余按名称升序。
pub fn list_topics(session: &ClusterSession, timeout: Duration) -> KmResult<Vec<TopicSummary>> {
    let md = session
        .client()
        .fetch_metadata(None, timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let mut out: Vec<TopicSummary> = md
        .topics()
        .iter()
        .map(|t| {
            let parts = t.partitions();
            let replication = parts
                .first()
                .map(|p| p.replicas().len() as u32)
                .unwrap_or(0);
            TopicSummary {
                name: t.name().to_string(),
                partition_count: parts.len() as u32,
                replication_factor: replication,
                internal: t.name().starts_with("__"),
            }
        })
        .collect();
    out.sort_by(|a, b| {
        a.internal
            .cmp(&b.internal)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(out)
}

/// `topic_partitions`（BROWSE-05）：metadata 分区信息 + 每分区水位（并发 ≤ 16；sizeBytes 无数据源 → null）。
pub fn topic_partitions(
    session: &ClusterSession,
    topic: &str,
    timeout: Duration,
) -> KmResult<Vec<PartitionInfo>> {
    let md = session
        .client()
        .fetch_metadata(Some(topic), timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let t = topic_meta(&md, session, topic)?;
    let mut parts: Vec<(i32, Option<i32>, Vec<i32>, Vec<i32>)> = t
        .partitions()
        .iter()
        .map(|p| {
            let leader = if p.leader() >= 0 {
                Some(p.leader())
            } else {
                None
            };
            (p.id(), leader, p.replicas().to_vec(), p.isr().to_vec())
        })
        .collect();
    parts.sort_by_key(|x| x.0);
    let targets: Vec<(String, i32)> = parts.iter().map(|(id, ..)| (topic.to_string(), *id)).collect();
    let wm = fetch_watermarks_batch(session.client(), &targets, timeout);
    let mut out = Vec::with_capacity(parts.len());
    for (i, (id, leader, replicas, isr)) in parts.into_iter().enumerate() {
        let (log_start, log_end) = match &wm[i] {
            Ok((low, high)) => (*low, *high),
            Err(e) => return Err(session.map_kafka_err(e, Stage::Admin)),
        };
        out.push(PartitionInfo {
            partition: id,
            leader,
            replicas,
            isr,
            log_start: log_start.to_string(),
            log_end: log_end.to_string(),
            size_bytes: None,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct TopicBase {
    pub name: String,
    pub internal: bool,
    pub partition_count: u32,
    pub replication_factor: u32,
}

/// metadata 中的 Topic 基础信息（不存在/异常 → topic_not_found 等）。
pub fn topic_base(session: &ClusterSession, topic: &str, timeout: Duration) -> KmResult<TopicBase> {
    let md = session
        .client()
        .fetch_metadata(Some(topic), timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let t = topic_meta(&md, session, topic)?;
    let parts = t.partitions();
    Ok(TopicBase {
        name: t.name().to_string(),
        internal: t.name().starts_with("__"),
        partition_count: parts.len() as u32,
        replication_factor: parts
            .first()
            .map(|p| p.replicas().len() as u32)
            .unwrap_or(0),
    })
}

/// DescribeConfigs（BROWSE-06）：敏感值掩码；source=Default 或 is_default 标记为默认值。
pub async fn describe_topic_configs(
    session: &ClusterSession,
    topic: &str,
    timeout: Duration,
) -> KmResult<Vec<TopicConfigItem>> {
    let spec = ResourceSpecifier::Topic(topic);
    let opts = session.admin_options(timeout);
    let results = session
        .admin
        .describe_configs([&spec], &opts)
        .await
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let first = results
        .into_iter()
        .next()
        .ok_or_else(|| KmError::unknown("DescribeConfigs 未返回结果").retryable())?;
    match first {
        Ok(resource) => {
            let mut items: Vec<TopicConfigItem> = resource
                .entries
                .into_iter()
                .map(|c| TopicConfigItem {
                    name: c.name,
                    value: if c.is_sensitive {
                        Some("***".to_string())
                    } else {
                        c.value
                    },
                    read_only: c.is_read_only,
                    is_default: c.is_default || matches!(c.source, ConfigSource::Default),
                })
                .collect();
            items.sort_by(|a, b| a.name.cmp(&b.name));
            Ok(items)
        }
        Err(code) => Err(if code == RDKafkaErrorCode::UnknownTopicOrPartition {
            topic_not_found(topic)
        } else {
            session.map_code_err(code, Stage::Admin)
        }),
    }
}

/// 校验 Topic 存在且（若指定）分区号有效（发送前校验）。
pub fn validate_topic_partition(
    session: &ClusterSession,
    topic: &str,
    partition: Option<i32>,
    timeout: Duration,
) -> KmResult<()> {
    let md = session
        .client()
        .fetch_metadata(Some(topic), timeout)
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    let t = topic_meta(&md, session, topic)?;
    if let Some(p) = partition {
        if !t.partitions().iter().any(|mp| mp.id() == p) {
            let count = t.partitions().len();
            return Err(
                KmError::invalid_input(format!(
                    "分区号 {p} 无效：Topic「{topic}」的分区范围是 0–{}",
                    count.saturating_sub(1)
                ))
                .field("partition")
                .hint("请选择该 Topic 的有效分区"),
            );
        }
    }
    Ok(())
}

/// CreateTopics（TOPIC-01）：配置项重复 key 以后者为准；错误码映射到字段级 KmError。
pub async fn create_topic(
    session: &ClusterSession,
    req: &CreateTopicRequest,
    timeout: Duration,
) -> KmResult<()> {
    let mut cfg_pairs: Vec<(String, String)> = Vec::new();
    for c in &req.configs {
        let key = c.key.trim();
        if key.is_empty() {
            continue;
        }
        if let Some(existing) = cfg_pairs.iter_mut().find(|(k, _)| k == key) {
            existing.1 = c.value.clone();
        } else {
            cfg_pairs.push((key.to_string(), c.value.clone()));
        }
    }
    let mut new_topic = NewTopic::new(
        &req.name,
        req.partitions,
        TopicReplication::Fixed(req.replication_factor),
    );
    for (k, v) in &cfg_pairs {
        new_topic = new_topic.set(k, v);
    }
    let opts = session.admin_options(timeout);
    let results = session
        .admin
        .create_topics([&new_topic], &opts)
        .await
        .map_err(|e| session.map_kafka_err(&e, Stage::Admin))?;
    for r in results {
        match r {
            Ok(_) => return Ok(()),
            Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {
                return Err(KmError::new(
                    ErrorCode::TopicAlreadyExists,
                    format!("Topic「{}」已存在（TOPIC_ALREADY_EXISTS）", req.name),
                )
                .field("name")
                .hint("请更换名称后重试（EX-18）"));
            }
            Err((_, code)) => {
                let mut e = session.map_code_err(code, Stage::Admin);
                match code {
                    RDKafkaErrorCode::InvalidTopic => {
                        e.field = Some("name".to_string());
                    }
                    RDKafkaErrorCode::InvalidPartitions => {
                        e.field = Some("partitions".to_string());
                    }
                    RDKafkaErrorCode::InvalidReplicationFactor => {
                        e.field = Some("replicationFactor".to_string());
                    }
                    _ => {}
                }
                return Err(e);
            }
        }
    }
    Err(KmError::unknown("CreateTopics 未返回结果").retryable())
}

/// 新建 Topic 后等待元数据/Leader 就绪（W0 04 §6.3：KRaft 元数据传播窗口，需短重试）。
pub fn wait_topic_ready(session: &ClusterSession, topic: &str, timeout: Duration) -> KmResult<()> {
    let mut last: Option<KmError> = None;
    for _ in 0..TOPIC_READY_RETRIES {
        match session.client().fetch_metadata(Some(topic), timeout) {
            Ok(md) => {
                if let Some(t) = md.topics().iter().find(|t| t.name() == topic) {
                    let parts = t.partitions();
                    if t.error().is_none()
                        && !parts.is_empty()
                        && parts.iter().all(|p| p.leader() >= 0)
                    {
                        return Ok(());
                    }
                }
            }
            Err(e) => last = Some(session.map_kafka_err(&e, Stage::Admin)),
        }
        std::thread::sleep(TOPIC_READY_RETRY_INTERVAL);
    }
    Err(last.unwrap_or_else(|| {
        KmError::new(
            ErrorCode::BrokerUnavailable,
            format!("新建 Topic「{topic}」的元数据尚未就绪"),
        )
        .retryable()
        .hint("请稍后刷新 Topic 列表或属性重试（EX-18）")
    }))
}

pub fn admin_timeout() -> Duration {
    ADMIN_OP_TIMEOUT
}

/// 组装 TopicProperties（调用方已取得 base 并完成 describe_configs）。
pub fn assemble_topic_properties(base: TopicBase, configs: Vec<TopicConfigItem>) -> TopicProperties {
    TopicProperties {
        name: base.name,
        internal: base.internal,
        partition_count: base.partition_count,
        replication_factor: base.replication_factor,
        configs,
    }
}
