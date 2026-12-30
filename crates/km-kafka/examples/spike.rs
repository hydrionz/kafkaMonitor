//! W0 rdkafka API spike：对真实 Kafka Broker 逐项验证 02 §13 要求的 API。
//!
//! 运行：cargo run -p km-kafka --example spike -- [bootstrap] [topic] [group]
//! 默认：localhost:9092 km-w0-spike km-w0-spike-group
//!
//! 验证项：metadata / watermarks / offsets_for_times / 消费组 describe + list offsets /
//! 创建 Topic / BaseConsumer assign+seek / FutureProducer 幂等发送。
//! 断言基于本次运行的投递 offset 与 watermark 对比，可在同一主题上重复运行。

use std::collections::HashSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::{ClientConfig, FromClientConfig};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;

const PARTITIONS: i32 = 3;
const MSGS_PER_PARTITION: i64 = 2;

type Res = Result<(), String>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn pass(name: &str, detail: impl AsRef<str>) {
    println!("[PASS] {name}: {}", detail.as_ref());
}

fn base_cfg(bootstrap: &str) -> ClientConfig {
    let mut c = ClientConfig::new();
    c.set("bootstrap.servers", bootstrap);
    c
}

fn consumer_cfg(bootstrap: &str, group: &str) -> ClientConfig {
    let mut c = base_cfg(bootstrap);
    c.set("group.id", group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    c
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let bootstrap = args.next().unwrap_or_else(|| "localhost:9092".into());
    let topic = args.next().unwrap_or_else(|| "km-w0-spike".into());
    let group = args.next().unwrap_or_else(|| "km-w0-spike-group".into());

    match run(&bootstrap, &topic, &group).await {
        Ok(()) => println!(
            "[DONE] 全部检查通过 (bootstrap={bootstrap}, topic={topic}, group={group})"
        ),
        Err(e) => {
            println!("[FAIL] {e}");
            std::process::exit(1);
        }
    }
}

async fn run(bootstrap: &str, topic: &str, group: &str) -> Res {
    // 1. 创建 Topic
    let admin: AdminClient<DefaultClientContext> =
        AdminClient::from_config(&base_cfg(bootstrap)).map_err(|e| format!("admin client: {e}"))?;
    let new_topic = NewTopic::new(topic, PARTITIONS, TopicReplication::Fixed(1));
    let opts = AdminOptions::new().request_timeout(Some(Timeout::After(Duration::from_secs(15))));
    let results = admin
        .create_topics([&new_topic], &opts)
        .await
        .map_err(|e| format!("create_topics: {e}"))?;
    for r in results {
        match r {
            Ok(name) => pass(
                "admin.create_topics",
                format!("创建主题 '{name}'（{PARTITIONS} 分区，RF=1）"),
            ),
            Err((name, RDKafkaErrorCode::TopicAlreadyExists)) => pass(
                "admin.create_topics",
                format!("主题 '{name}' 已存在（重复运行）"),
            ),
            Err((name, code)) => return Err(format!("create_topics '{name}': {code:?}")),
        }
    }

    let reader: BaseConsumer =
        BaseConsumer::from_config(&consumer_cfg(bootstrap, &format!("{group}-reader")))
            .map_err(|e| format!("reader consumer: {e}"))?;

    // 2. Metadata
    let md_detail = loop_metadata(&reader, topic).await?;
    pass("metadata", md_detail);

    // 生产前水位（用于计算本次消息的预期 offset）。
    // 新建主题后 KRaft 元数据传播有短暂窗口，刚创建即查 leader 可能 NotLeaderForPartition，需重试。
    let mut wm_before = Vec::new();
    for p in 0..PARTITIONS {
        let wm = watermarks_with_retry(&reader, topic, p).await?;
        wm_before.push(wm);
    }

    // 3. FutureProducer 幂等发送（acks=all + enable.idempotence=true）
    let mut pcfg = base_cfg(bootstrap);
    pcfg.set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "30000");
    let producer: FutureProducer =
        FutureProducer::from_config(&pcfg).map_err(|e| format!("FutureProducer: {e}"))?;

    let t0 = now_ms();
    let mut delivered: Vec<Vec<i64>> = vec![Vec::new(); PARTITIONS as usize];
    let mut first_ts: Vec<Option<i64>> = vec![None; PARTITIONS as usize];
    let mut first_delivery = String::new();
    for p in 0..PARTITIONS {
        for i in 0..MSGS_PER_PARTITION {
            let key = format!("w0-{p}-{i}");
            let payload = format!("km w0 spike payload p{p} #{i}");
            let record = FutureRecord::<str, str>::to(topic)
                .partition(p)
                .key(key.as_str())
                .payload(payload.as_str())
                .headers(
                    OwnedHeaders::new().insert(Header {
                        key: "x-w0",
                        value: Some("spike"),
                    }),
                );
            match producer.send(record, Duration::from_secs(10)).await {
                Ok(d) => {
                    if d.partition != p {
                        return Err(format!("send: 指定分区 p{p}，实际投递到 p{}", d.partition));
                    }
                    if first_delivery.is_empty() {
                        first_delivery = format!(
                            "partition={} offset={} timestamp(ms)={:?}",
                            d.partition,
                            d.offset,
                            d.timestamp.to_millis()
                        );
                    }
                    if i == 0 {
                        first_ts[p as usize] = d.timestamp.to_millis();
                    }
                    delivered[p as usize].push(d.offset);
                }
                Err((e, _)) => return Err(format!("send p{p}#{i}: {e}")),
            }
        }
    }
    let t1 = now_ms();
    let expected_offsets: Vec<i64> = (0..PARTITIONS)
        .map(|p| wm_before[p as usize].1)
        .collect();
    for p in 0..PARTITIONS as usize {
        let want: Vec<i64> = (expected_offsets[p]..expected_offsets[p] + MSGS_PER_PARTITION).collect();
        if delivered[p] != want {
            return Err(format!(
                "produce: p{p} 投递 offsets {:?}，期望 {:?}",
                delivered[p], want
            ));
        }
    }
    pass(
        "produce/idempotent",
        format!(
            "acks=all + enable.idempotence=true，{} 条均收到 delivery report（耗时 {}ms）；首条 {}；offsets p0={:?} p1={:?} p2={:?}",
            PARTITIONS * MSGS_PER_PARTITION as i32,
            t1 - t0,
            first_delivery,
            delivered[0],
            delivered[1],
            delivered[2]
        ),
    );

    // 4. Watermarks
    let mut wm_after = Vec::new();
    let mut wm_detail = Vec::new();
    for p in 0..PARTITIONS {
        let (low, high) = reader
            .fetch_watermarks(topic, p, Duration::from_secs(10))
            .map_err(|e| format!("fetch_watermarks(p{p}): {e}"))?;
        let expected_high = wm_before[p as usize].1 + MSGS_PER_PARTITION;
        if high != expected_high {
            return Err(format!(
                "watermarks p{p}: low={low} high={high}，期望 high={expected_high}"
            ));
        }
        wm_after.push((low, high));
        wm_detail.push(format!("p{p}: low={low} high={high}"));
    }
    pass(
        "watermarks",
        format!("fetch_watermarks -> {}（与本次投递 offset 一致）", wm_detail.join("; ")),
    );

    // 5. offsets_for_times（用本次各分区首条消息的真实时间戳查询 → 应定位回该首条 offset）
    let mut ts_tpl = TopicPartitionList::new();
    for p in 0..PARTITIONS {
        let ts = first_ts[p as usize]
            .ok_or_else(|| format!("produce: p{p} 首条消息未携带时间戳"))?;
        ts_tpl
            .add_partition_offset(topic, p, Offset::Offset(ts))
            .map_err(|e| format!("offsets_for_times tpl(p{p}): {e}"))?;
    }
    let found = reader
        .offsets_for_times(ts_tpl, Duration::from_secs(10))
        .map_err(|e| format!("offsets_for_times: {e}"))?;
    let mut ts_detail = Vec::new();
    for e in found.elements() {
        let p = e.partition();
        let expected = expected_offsets[p as usize];
        let ts = first_ts[p as usize].unwrap_or_default();
        match e.offset() {
            Offset::Offset(o) if o == expected => {
                ts_detail.push(format!("p{p}: ts={ts} -> offset={o}"));
            }
            other => {
                return Err(format!(
                    "offsets_for_times p{p}: ts={ts} 期望 offset={expected}，实际 {other:?}"
                ));
            }
        }
    }
    if ts_detail.len() != PARTITIONS as usize {
        return Err(format!(
            "offsets_for_times: 返回 {} 个分区，期望 {PARTITIONS}",
            ts_detail.len()
        ));
    }
    pass(
        "offsets_for_times",
        format!("{}（= 本次首批消息 offset）", ts_detail.join("; ")),
    );

    // 6. BaseConsumer assign + seek
    let assign_consumer: BaseConsumer = BaseConsumer::from_config(&consumer_cfg(
        bootstrap,
        &format!("{group}-assign"),
    ))
    .map_err(|e| format!("assign consumer: {e}"))?;
    let mut assign_tpl = TopicPartitionList::new();
    assign_tpl
        .add_partition_offset(topic, 0, Offset::Beginning)
        .map_err(|e| format!("assign tpl: {e}"))?;
    assign_consumer
        .assign(&assign_tpl)
        .map_err(|e| format!("assign: {e}"))?;
    let target = expected_offsets[0] + 1;
    assign_consumer
        .seek(topic, 0, Offset::Offset(target), Duration::from_secs(10))
        .map_err(|e| format!("seek: {e}"))?;
    let mut first = None;
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && first.is_none() {
        match assign_consumer.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => first = Some((m.partition(), m.offset())),
            Some(Err(e)) => return Err(format!("assign+seek poll: {e}")),
            None => {}
        }
    }
    match first {
        Some((p, off)) if p == 0 && off == target => pass(
            "assign+seek",
            format!("assign p0@Beginning → seek Offset({target}) → 首条 poll 到 p{p} offset={off}"),
        ),
        Some((p, off)) => {
            return Err(format!(
                "assign+seek: 期望 p0 offset={target}，实际 p{p} offset={off}"
            ));
        }
        None => {
            return Err(format!(
                "assign+seek: 20s 内未 poll 到 offset={target} 的消息"
            ));
        }
    }

    // 7. 消费组 describe（fetch_group_list）+ list offsets（committed_offsets）
    //    rdkafka 0.40 未暴露 Admin 的 ListConsumerGroups/DescribeConsumerGroups/
    //    ListConsumerGroupOffsets；此路径替代验证（R5 结论见 W0 报告）。
    let gconsumer: BaseConsumer = BaseConsumer::from_config(&consumer_cfg(bootstrap, group))
        .map_err(|e| format!("group consumer: {e}"))?;
    gconsumer
        .subscribe(&[topic])
        .map_err(|e| format!("subscribe: {e}"))?;
    let mut seen = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && seen.len() < PARTITIONS as usize {
        match gconsumer.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => {
                seen.insert(m.partition());
            }
            Some(Err(e)) => return Err(format!("group poll: {e}")),
            None => {}
        }
    }
    if seen.len() < PARTITIONS as usize {
        return Err(format!(
            "group consume: 30s 内仅从 {}/{} 个分区消费到消息",
            seen.len(),
            PARTITIONS
        ));
    }
    gconsumer
        .commit_consumer_state(CommitMode::Sync)
        .map_err(|e| format!("commit_consumer_state: {e}"))?;

    let groups = reader
        .fetch_group_list(Some(group), Duration::from_secs(10))
        .map_err(|e| format!("fetch_group_list: {e}"))?;
    let g = groups
        .groups()
        .iter()
        .find(|g| g.name() == group)
        .ok_or_else(|| format!("fetch_group_list: 未找到 group '{group}'"))?;
    let members: Vec<String> = g
        .members()
        .iter()
        .map(|m| {
            format!(
                "id={} clientId={} host={} assignmentBytes={}",
                m.id(),
                m.client_id(),
                m.client_host(),
                m.assignment().map_or(0, |b| b.len())
            )
        })
        .collect();
    if members.is_empty() {
        return Err("fetch_group_list: group members 为空".into());
    }
    pass(
        "group describe",
        format!(
            "fetch_group_list(Some('{group}')) -> state={}, protocol={}, protocolType={}, members=[{}]",
            g.state(),
            g.protocol(),
            g.protocol_type(),
            members.join(", ")
        ),
    );

    let mut committed_tpl = TopicPartitionList::new();
    for p in 0..PARTITIONS {
        committed_tpl.add_partition(topic, p);
    }
    let committed = gconsumer
        .committed_offsets(committed_tpl, Duration::from_secs(10))
        .map_err(|e| format!("committed_offsets: {e}"))?;
    let mut lag_detail = Vec::new();
    for e in committed.elements() {
        let p = e.partition();
        let high = wm_after[p as usize].1;
        match e.offset() {
            Offset::Offset(c) if c > 0 && c <= high => {
                lag_detail.push(format!("p{p}: committed={c} high={high} lag={}", high - c));
            }
            other => {
                return Err(format!(
                    "committed_offsets p{p}: 非预期 offset {other:?}（high={high}）"
                ));
            }
        }
    }
    if lag_detail.len() != PARTITIONS as usize {
        return Err(format!(
            "committed_offsets: 返回 {} 个分区，期望 {PARTITIONS}",
            lag_detail.len()
        ));
    }
    pass(
        "group offsets + lag",
        format!(
            "committed_offsets(tpl) -> {}（lag = high - committed）",
            lag_detail.join("; ")
        ),
    );

    drop(gconsumer);
    drop(assign_consumer);
    drop(producer);
    drop(admin);
    drop(reader);
    Ok(())
}

async fn watermarks_with_retry(
    reader: &BaseConsumer,
    topic: &str,
    partition: i32,
) -> Result<(i64, i64), String> {
    let mut last_err = String::new();
    for _ in 0..20 {
        match reader.fetch_watermarks(topic, partition, Duration::from_secs(10)) {
            Ok(wm) => return Ok(wm),
            Err(e) => last_err = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!(
        "fetch_watermarks(p{partition}) 重试 20 次仍失败: {last_err}"
    ))
}

async fn loop_metadata(reader: &BaseConsumer, topic: &str) -> Result<String, String> {
    for attempt in 1..=20 {
        let md = reader
            .fetch_metadata(Some(topic), Duration::from_secs(10))
            .map_err(|e| format!("metadata: {e}"))?;
        if let Some(t) = md.topics().iter().find(|t| t.name() == topic) {
            let parts = t.partitions();
            if parts.len() == PARTITIONS as usize && parts.iter().all(|p| p.leader() >= 0) {
                let brokers: Vec<String> = md
                    .brokers()
                    .iter()
                    .map(|b| format!("{}:{} (id={})", b.host(), b.port(), b.id()))
                    .collect();
                let plist: Vec<String> = parts
                    .iter()
                    .map(|p| {
                        format!(
                            "p{}(leader={}, replicas={:?}, isr={:?})",
                            p.id(),
                            p.leader(),
                            p.replicas(),
                            p.isr()
                        )
                    })
                    .collect();
                return Ok(format!(
                    "brokers=[{}]; topic partitions=[{}]",
                    brokers.join(", "),
                    plist.join(", ")
                ));
            }
        }
        if attempt == 20 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!("metadata: topic '{topic}' 未在 20 次尝试后就绪"))
}
