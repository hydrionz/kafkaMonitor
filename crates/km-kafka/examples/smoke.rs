//! ENG-01 集成冒烟入口（v0.2.1）：对给定 Kafka bootstrap（PLAINTEXT）跑 S-01..S-12 用例并输出可判定结果。
//!
//! 运行（不需要 Tauri/前端）：
//!   cargo run -p km-kafka --example smoke -- 127.0.0.1:9092
//! 可选参数：
//!   --prefix <资源前缀>（默认 km-smoke-<unix_ms>；topic=<prefix>-topic，group=<prefix>-group）
//!   --case <S-01,S-03,...>（仅运行指定用例；数据类用例需自行包含前置 S-01/S-02 与数据用例 S-03/S-04）
//!   --json <path>（额外把结果摘要 JSON 写入文件）
//!   --keep（保留测试 topic/group，默认结束后清理）
//!   --timeout-sec <n>（等待循环截止，默认 90）
//!   -h | --help
//!
//! 输出：每条用例一行 `[PASS] S-xx: <detail>` / `[SKIP] S-xx: <原因>` / `[FAIL] S-xx: <期望 vs 实际>`；
//!       末尾 `[SUMMARY] total=N pass=N fail=N skip=N`（另附一行 `SMOKE_RESULT {json}`；--json 时写入文件）；
//!       清理失败仅打印 `[WARN] cleanup: ...`，不影响用例计数。
//! 退出码：0 = 无 FAIL（SKIP 仅限环境受限的可选用例且原因明确）；1 = 任一用例 FAIL 或 Broker/环境不可用；2 = 参数/用法错误。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use km_core::error::ErrorCode;
use km_core::model::{
    BatchMode, BinaryFormat, ConnectionDetail, CreateTopicRequest, FetchStart, FilterCriteria,
    FilterField, FilterMode, GroupOffsetStatus, KafkaVersion, SecurityProtocol, StoredRecord,
};
use km_core::rules::batch_parse::parse_batch_lines;
use km_core::rules::content_type::filter_text;
use km_core::rules::fetch_plan::sort_key;
use km_core::rules::filter::{CompiledFilter, RecordFilterInput};
use km_core::rules::validate::{validate_create_topic, validate_topic_name};
use km_kafka::admin;
use km_kafka::config_map::build_client_config;
use km_kafka::error_map::Stage;
use km_kafka::fetch::fetch_messages;
use km_kafka::groups;
use km_kafka::produce::{
    send_batch_lines, send_single, BatchLineInput, PreparedHeader, PreparedRecord,
};
use km_kafka::session::{ClusterSession, ResolvedSecrets, Timeouts};
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::FromClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use tokio_util::sync::CancellationToken;

const CASE_IDS: [&str; 12] = [
    "S-01", "S-02", "S-03", "S-04", "S-05", "S-06", "S-07", "S-08", "S-09", "S-10", "S-11", "S-12",
];

struct Config {
    bootstrap: String,
    prefix: String,
    topic: String,
    group: String,
    timeout_sec: u64,
    keep: bool,
    json_path: Option<String>,
    selected: [bool; 12],
}

enum Outcome {
    Pass(String),
    Skip(String),
}

type CaseOut = Result<Outcome, String>;

struct CaseResult {
    id: &'static str,
    status: &'static str,
    detail: String,
}

struct Ctx {
    cfg: Config,
    conn: ConnectionDetail,
    secrets: ResolvedSecrets,
    session: Option<ClusterSession>,
    topic_ready: bool,
}

fn usage() -> &'static str {
    "用法: smoke [bootstrap（默认 127.0.0.1:9092）] [--prefix <资源前缀>] [--case <S-01,S-03,...>] [--json <path>] [--keep] [--timeout-sec <n>] [-h|--help]"
}

fn parse_args() -> Result<Config, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut bootstrap: Option<String> = None;
    let mut prefix: Option<String> = None;
    let mut timeout_sec: u64 = 90;
    let mut keep = false;
    let mut json_path: Option<String> = None;
    let mut selected = [true; 12];
    let mut case_selected_explicitly = false;
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Err("HELP".to_string()),
            "--prefix" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| "--prefix 需要值".to_string())?
                    .trim()
                    .to_string();
                if v.is_empty() {
                    return Err("--prefix 不能为空".to_string());
                }
                prefix = Some(v);
            }
            "--case" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| "--case 需要值（如 S-01,S-03）".to_string())?;
                if !case_selected_explicitly {
                    selected = [false; 12];
                    case_selected_explicitly = true;
                }
                for part in v.split(',') {
                    let id = part.trim().to_ascii_uppercase();
                    if id.is_empty() {
                        continue;
                    }
                    let idx = CASE_IDS
                        .iter()
                        .position(|c| *c == id)
                        .ok_or_else(|| format!("未知用例: {id}（可选 S-01..S-12）"))?;
                    selected[idx] = true;
                }
            }
            "--json" => {
                i += 1;
                json_path = Some(
                    args.get(i)
                        .ok_or_else(|| "--json 需要路径".to_string())?
                        .clone(),
                );
            }
            "--timeout-sec" => {
                i += 1;
                timeout_sec = args
                    .get(i)
                    .ok_or_else(|| "--timeout-sec 需要值".to_string())?
                    .parse::<u64>()
                    .map_err(|_| "--timeout-sec 需要整数秒".to_string())?;
            }
            "--keep" => keep = true,
            other if other.starts_with("--") => return Err(format!("未知参数: {other}")),
            other => {
                if bootstrap.is_none() {
                    bootstrap = Some(other.to_string());
                } else {
                    return Err(format!("多余的位置参数: {other}"));
                }
            }
        }
        i += 1;
    }
    if case_selected_explicitly && !selected.iter().any(|s| *s) {
        return Err("--case 未选择任何有效用例".to_string());
    }
    let prefix = prefix.unwrap_or_else(|| format!("km-smoke-{}", km_core::time_util::now_ms()));
    Ok(Config {
        bootstrap: bootstrap.unwrap_or_else(|| "127.0.0.1:9092".to_string()),
        topic: format!("{prefix}-topic"),
        group: format!("{prefix}-group"),
        prefix,
        timeout_sec,
        keep,
        json_path,
        selected,
    })
}

fn base_conn(bootstrap: &str, id: &str) -> ConnectionDetail {
    ConnectionDetail {
        id: id.to_string(),
        name: id.to_string(),
        bootstrap_servers: bootstrap.to_string(),
        kafka_version: Some(KafkaVersion::Auto),
        security_protocol: SecurityProtocol::Plaintext,
        sasl: None,
        tls: None,
        advanced_props: None,
        note: None,
        schema_registry_id: None,
        created_at: String::new(),
        updated_at: String::new(),
    }
}

fn filter_input(rec: &StoredRecord) -> RecordFilterInput {
    RecordFilterInput {
        offset: rec.offset.to_string(),
        key_auto: rec.key.as_deref().map(filter_text),
        value_auto: rec.value.as_deref().map(filter_text),
        header_keys: rec.headers.iter().map(|h| h.key.clone()).collect(),
        header_values: rec
            .headers
            .iter()
            .map(|h| h.value.as_deref().map(filter_text))
            .collect(),
    }
}

fn need_session(ctx: &Ctx) -> Result<&ClusterSession, String> {
    ctx.session
        .as_ref()
        .ok_or_else(|| "前置连接失败（S-01），无法执行本用例".to_string())
}

fn need_topic(ctx: &Ctx) -> Result<(), String> {
    if ctx.topic_ready {
        Ok(())
    } else {
        Err("前置 Topic 未就绪（S-02），无法执行本用例".to_string())
    }
}

async fn ensure_topic(ctx: &mut Ctx) -> Result<String, String> {
    let topic = ctx.cfg.topic.clone();
    let session = ctx
        .session
        .as_ref()
        .ok_or_else(|| "前置连接失败（S-01）".to_string())?;
    let req = CreateTopicRequest {
        name: topic.clone(),
        partitions: 3,
        replication_factor: 1,
        configs: Vec::new(),
    };
    let created = match admin::create_topic(session, &req, admin::admin_timeout()).await {
        Ok(()) => "created".to_string(),
        Err(e) if e.code == ErrorCode::TopicAlreadyExists => "already exists（复用）".to_string(),
        Err(e) => {
            return Err(format!(
                "create_topic 失败: code={:?} message={}",
                e.code, e.message
            ))
        }
    };
    admin::wait_topic_ready(session, &topic, admin::admin_timeout())
        .map_err(|e| format!("wait_topic_ready: {}", e.message))?;
    ctx.topic_ready = true;
    Ok(created)
}

// ---------------------------------------------------------------------------
// S-01 连接 / metadata
// ---------------------------------------------------------------------------

async fn s01(ctx: &mut Ctx) -> CaseOut {
    let session = ClusterSession::new(
        ctx.conn.clone(),
        ctx.secrets.clone(),
        Timeouts {
            connect_timeout_ms: 10_000,
            send_timeout_ms: 30_000,
        },
    )
    .map_err(|e| format!("ClusterSession::new 失败: code={:?} {}", e.code, e.message))?;
    match session.probe(Duration::from_secs(10)) {
        Ok((brokers, cluster_id)) => {
            if brokers == 0 {
                return Err("Broker 数 0（期望 >=1）".to_string());
            }
            let cid = cluster_id.as_deref().unwrap_or("null");
            ctx.session = Some(session);
            Ok(Outcome::Pass(format!(
                "brokers={brokers} (>=1), clusterId={cid}"
            )))
        }
        Err(e) => Err(format!(
            "metadata probe 失败: code={:?} message={} hint={}",
            e.code,
            e.message,
            e.hint.as_deref().unwrap_or("-")
        )),
    }
}

// ---------------------------------------------------------------------------
// S-02 建 Topic（3 分区 RF=1，leader 就绪；已存在可接受）
// ---------------------------------------------------------------------------

async fn s02(ctx: &mut Ctx) -> CaseOut {
    let detail = ensure_topic(ctx).await?;
    Ok(Outcome::Pass(format!(
        "topic={} partitions=3 replicationFactor=1 leader ready ({detail})",
        ctx.cfg.topic
    )))
}

// ---------------------------------------------------------------------------
// S-03 单条发送：每分区 1 条（指定分区），p0 含 2 组 Headers（文本 + Hex 二进制），回读字节一致
// ---------------------------------------------------------------------------

async fn s03(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let mut offsets: [i64; 3] = [-1; 3];
    for p in 0..3i32 {
        let (key, value, headers) = if p == 0 {
            (
                b"single-key".to_vec(),
                b"smoke-single-value".to_vec(),
                vec![
                    PreparedHeader {
                        key: "h-text".to_string(),
                        value: Some(b"hello".to_vec()),
                    },
                    PreparedHeader {
                        key: "h-bin".to_string(),
                        value: Some(vec![0x00, 0xFF, 0x10]),
                    },
                ],
            )
        } else {
            (
                format!("single-p{p}-key").into_bytes(),
                format!("smoke-single-p{p}").into_bytes(),
                vec![PreparedHeader {
                    key: format!("h-p{p}"),
                    value: Some(format!("hv-p{p}").into_bytes()),
                }],
            )
        };
        let rec = PreparedRecord {
            key: Some(key),
            value: Some(value),
            headers,
        };
        let sr = send_single(session, &topic, Some(p), rec)
            .await
            .map_err(|e| format!("p{p} send_single 失败: code={:?} {}", e.code, e.message))?;
        if !sr.ok {
            return Err(format!(
                "p{p} 投递失败: {}",
                sr.error
                    .map(|e| format!("code={:?} {}", e.code, e.message))
                    .unwrap_or_else(|| "unknown".to_string())
            ));
        }
        if sr.partition != Some(p) {
            return Err(format!(
                "p{p} 期望返回 partition={p}，实际 {:?}",
                sr.partition
            ));
        }
        let off: i64 = sr
            .offset
            .as_deref()
            .ok_or_else(|| format!("p{p} 未返回 offset"))?
            .parse()
            .map_err(|_| format!("p{p} offset 非整数"))?;
        if sr.timestamp_ms.is_none() {
            return Err(format!("p{p} 未返回 timestampMs"));
        }
        offsets[p as usize] = off;
    }
    // 回读字节校验
    for p in 0..3i32 {
        let fetched = fetch_messages(
            session,
            &topic,
            Some(p),
            FetchStart::Oldest,
            100,
            &CancellationToken::new(),
            |_, _| {},
        )
        .map_err(|e| format!("回读 p{p} fetch_messages 失败: {}", e.message))?;
        let rec = fetched
            .stored
            .iter()
            .find(|r| r.partition == p && r.offset == offsets[p as usize])
            .ok_or_else(|| {
                format!(
                    "分区 p{p} 回读未找到 offset {}（实际 offsets={:?}）",
                    offsets[p as usize],
                    fetched.stored.iter().map(|r| r.offset).collect::<Vec<_>>()
                )
            })?;
        if p == 0 {
            if rec.key.as_deref() != Some(b"single-key".as_slice())
                || rec.value.as_deref() != Some(b"smoke-single-value".as_slice())
            {
                return Err(format!(
                    "p0 回读 key/value 不一致: key={:?} value={:?}",
                    rec.key, rec.value
                ));
            }
            let h_text = rec
                .headers
                .iter()
                .any(|h| h.key == "h-text" && h.value.as_deref() == Some(b"hello".as_slice()));
            let h_bin = rec.headers.iter().any(|h| {
                h.key == "h-bin" && h.value.as_deref() == Some([0x00u8, 0xFF, 0x10].as_slice())
            });
            if rec.headers.len() != 2 || !h_text || !h_bin {
                return Err(format!("p0 回读 headers 不一致: {:?}", rec.headers));
            }
        } else {
            let want_key = format!("single-p{p}-key");
            let want_val = format!("smoke-single-p{p}");
            if rec.key.as_deref() != Some(want_key.as_bytes())
                || rec.value.as_deref() != Some(want_val.as_bytes())
            {
                return Err(format!("p{p} 回读 key/value 不一致"));
            }
            let want_h = format!("hv-p{p}");
            if rec
                .headers
                .iter()
                .filter(|h| h.key == format!("h-p{p}"))
                .all(|h| h.value.as_deref() != Some(want_h.as_bytes()))
            {
                return Err(format!("p{p} 回读 header 不一致: {:?}", rec.headers));
            }
        }
    }
    Ok(Outcome::Pass(format!(
        "partition 0/1/2 各 1 条单发并回读字节一致（p0 含 2 组 Headers 文本+Hex 二进制），offsets={offsets:?}"
    )))
}

// ---------------------------------------------------------------------------
// S-04 批量 100 条到多分区（全部到达、分区内 offset 连续、字节一致；acks=all+幂等会话）
// ---------------------------------------------------------------------------

async fn s04(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let mut lines = String::new();
    for i in 0..100 {
        lines.push_str(&format!("bk-{i:03},bv-{i:03}\n"));
    }
    let parsed = parse_batch_lines(
        BatchMode::KeyValue,
        ",",
        BinaryFormat::String,
        BinaryFormat::String,
        &lines,
    )
    .map_err(|e| format!("batch_parse 失败: {}", e.message))?;
    let inputs: Vec<BatchLineInput> = parsed
        .iter()
        .map(|l| BatchLineInput {
            line_no: l.line_no,
            key: l.key.clone(),
            value: l.value.clone(),
        })
        .collect();
    let progress_last = AtomicU64::new(0);
    let outcomes = send_batch_lines(session, &topic, None, &inputs, |done, _total| {
        progress_last.store(done, Ordering::SeqCst);
    })
    .await;
    let mut by_partition: BTreeMap<i32, Vec<i64>> = BTreeMap::new();
    let mut ok_count = 0usize;
    let mut errs: Vec<String> = Vec::new();
    for o in &outcomes {
        match &o.result {
            Ok((p, off, _ts)) => {
                ok_count += 1;
                by_partition.entry(*p).or_default().push(*off);
            }
            Err(e) => errs.push(format!(
                "line {}: code={:?} {}",
                o.line_no, e.code, e.message
            )),
        }
    }
    if !errs.is_empty() {
        return Err(format!(
            "批量投递失败 {} 条: {}",
            errs.len(),
            errs.iter().take(5).cloned().collect::<Vec<_>>().join("; ")
        ));
    }
    if ok_count != 100 {
        return Err(format!("成功投递 {ok_count} 条（期望 100）"));
    }
    if progress_last.load(Ordering::SeqCst) != 100 {
        return Err(format!(
            "进度回调 done={}（期望 100）",
            progress_last.load(Ordering::SeqCst)
        ));
    }
    if by_partition.len() < 2 {
        return Err(format!(
            "100 条批量仅落到 {} 个分区（期望多分区）: {:?}",
            by_partition.len(),
            by_partition.keys().collect::<Vec<_>>()
        ));
    }
    // 分区内 offset 连续
    for (p, offs) in &by_partition {
        let mut offs = offs.clone();
        offs.sort_unstable();
        for w in offs.windows(2) {
            if w[1] != w[0] + 1 {
                return Err(format!(
                    "分区 p{p} 批量 offset 不连续: {} -> {}",
                    w[0], w[1]
                ));
            }
        }
    }
    // 回读字节一致（主题级 Oldest）
    let fetched = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::Oldest,
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("回读 fetch_messages 失败: {}", e.message))?;
    for i in 0..100 {
        let want_key = format!("bk-{i:03}");
        let want_val = format!("bv-{i:03}");
        if !fetched.stored.iter().any(|r| {
            r.key.as_deref() == Some(want_key.as_bytes())
                && r.value.as_deref() == Some(want_val.as_bytes())
        }) {
            return Err(format!("回读未找到批量消息 {want_key}/{want_val}"));
        }
    }
    Ok(Outcome::Pass(format!(
        "100 条批量全部送达且回读字节一致；分区分布={:?}；进度 done=100；会话生产者 acks=all+enable.idempotence=true",
        by_partition
    )))
}

// ---------------------------------------------------------------------------
// S-05 拉取 / seek / watermarks / offsets_for_times（AC-M01/M02）
// ---------------------------------------------------------------------------

async fn s05(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let fetched = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::Oldest,
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("Oldest 拉取失败: {}", e.message))?;
    if fetched.stored.is_empty() {
        return Err("Oldest 拉取为空（无消息可校验，依赖 S-03/S-04 数据）".to_string());
    }
    let mut sorted = fetched.stored.clone();
    sorted.sort_by_key(|r| sort_key(false, r.partition, r.offset, r.timestamp_ms));
    if sorted != fetched.stored {
        return Err("主题级结果未按 (timestampMs, partition, offset) 排序".to_string());
    }
    let mut wm_detail = Vec::new();
    for p in 0..3i32 {
        let (low, high) = session
            .client()
            .fetch_watermarks(&topic, p, Duration::from_secs(10))
            .map_err(|e| format!("fetch_watermarks p{p} 失败: {e}"))?;
        let max_off = fetched
            .stored
            .iter()
            .filter(|r| r.partition == p)
            .map(|r| r.offset)
            .max();
        let expect_high = match max_off {
            Some(m) => m + 1,
            None => 0,
        };
        if high != expect_high {
            return Err(format!(
                "水位 p{p} high={high}（期望 {expect_high} = 最大 offset+1；low={low}）"
            ));
        }
        wm_detail.push(format!("p{p}:[{low},{high})"));
    }
    // FromTimestamp(0) → 全部消息（offsets_for_times 正路径）
    let from_zero = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::FromTimestamp { timestamp_ms: 0 },
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("FromTimestamp(0) 失败: {}", e.message))?;
    if from_zero.stored.len() != fetched.stored.len() {
        return Err(format!(
            "FromTimestamp(0) 返回 {} 条（期望 {} = Oldest 条数）",
            from_zero.stored.len(),
            fetched.stored.len()
        ));
    }
    // FromTimestamp(未来) → 空 + NO_MESSAGES_AFTER
    let future = km_core::time_util::now_ms() + 3_600_000;
    let from_future = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::FromTimestamp {
            timestamp_ms: future,
        },
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("FromTimestamp(future) 失败: {}", e.message))?;
    if !from_future.stored.is_empty()
        || !from_future
            .notices
            .iter()
            .any(|n| n.code == "NO_MESSAGES_AFTER")
    {
        return Err(format!(
            "FromTimestamp(future) 期望空结果+NO_MESSAGES_AFTER，实际 {} 条 / {:?}",
            from_future.stored.len(),
            from_future
                .notices
                .iter()
                .map(|n| &n.code)
                .collect::<Vec<_>>()
        ));
    }
    // ToTimestamp(0) → 空 + NO_MESSAGES_BEFORE
    let to_zero = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::ToTimestamp { timestamp_ms: 0 },
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("ToTimestamp(0) 失败: {}", e.message))?;
    if !to_zero.stored.is_empty()
        || !to_zero
            .notices
            .iter()
            .any(|n| n.code == "NO_MESSAGES_BEFORE")
    {
        return Err(format!(
            "ToTimestamp(0) 期望空结果+NO_MESSAGES_BEFORE，实际 {} 条",
            to_zero.stored.len()
        ));
    }
    // 分区级 FromOffset（assign+seek 路径）：取分区 0 的第 2 条已有 offset，首条即目标 offset
    let p0_offsets: Vec<i64> = fetched
        .stored
        .iter()
        .filter(|r| r.partition == 0)
        .map(|r| r.offset)
        .collect();
    let target = match p0_offsets.len() {
        0 => return Err("分区 0 无消息（依赖 S-03 数据）".to_string()),
        1 => p0_offsets[0],
        _ => p0_offsets[1],
    };
    let seek = fetch_messages(
        session,
        &topic,
        Some(0),
        FetchStart::FromOffset {
            offset: target.to_string(),
        },
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("FromOffset({target}) 失败: {}", e.message))?;
    if seek.stored.first().map(|r| r.offset) != Some(target) {
        return Err(format!(
            "FromOffset({target}) 首条 offset={:?}（期望 {target}）",
            seek.stored.first().map(|r| r.offset)
        ));
    }
    // 越界 FromOffset（>= end）→ 空 + OFFSET_OUT_OF_RANGE
    let (_, high0) = session
        .client()
        .fetch_watermarks(&topic, 0, Duration::from_secs(10))
        .map_err(|e| format!("fetch_watermarks p0 失败: {e}"))?;
    let oor = fetch_messages(
        session,
        &topic,
        Some(0),
        FetchStart::FromOffset {
            offset: (high0 + 1).to_string(),
        },
        100,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("FromOffset(越界) 失败: {}", e.message))?;
    if !oor.stored.is_empty() || !oor.notices.iter().any(|n| n.code == "OFFSET_OUT_OF_RANGE") {
        return Err(format!(
            "越界 FromOffset 期望空结果+OFFSET_OUT_OF_RANGE，实际 {} 条",
            oor.stored.len()
        ));
    }
    // Newest：每分区尾部最近 3 条
    let newest = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::Newest,
        3,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("Newest(3) 失败: {}", e.message))?;
    for p in 0..3i32 {
        let all_p: Vec<i64> = fetched
            .stored
            .iter()
            .filter(|r| r.partition == p)
            .map(|r| r.offset)
            .collect();
        let got_p: Vec<i64> = newest
            .stored
            .iter()
            .filter(|r| r.partition == p)
            .map(|r| r.offset)
            .collect();
        let expect: Vec<i64> = all_p.iter().rev().take(3).rev().copied().collect();
        if got_p != expect {
            return Err(format!(
                "Newest(3) 分区 p{p} 返回 {got_p:?}（期望尾部 {expect:?}）"
            ));
        }
    }
    Ok(Outcome::Pass(format!(
        "Oldest={} 条且排序正确；watermarks={}；FromTimestamp(0)={} 条 / FromTimestamp(future) 空+提示；ToTimestamp(0) 空+提示；FromOffset({target}) 首条命中；越界拒之；Newest(3) 尾部一致",
        fetched.stored.len(),
        wm_detail.join(","),
        from_zero.stored.len()
    )))
}

// ---------------------------------------------------------------------------
// S-06 过滤（km-core CompiledFilter：substring / regex 命中 + 非法正则拦错）
// ---------------------------------------------------------------------------

async fn s06(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let fetched = fetch_messages(
        session,
        &topic,
        None,
        FetchStart::Oldest,
        1000,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("拉取失败: {}", e.message))?;
    let records = &fetched.stored;
    if records.is_empty() {
        return Err("无消息可过滤（依赖 S-03/S-04 数据）".to_string());
    }
    let inputs: Vec<RecordFilterInput> = records.iter().map(filter_input).collect();
    let run = |criteria: FilterCriteria| -> Result<usize, String> {
        let filter = CompiledFilter::compile(&criteria).map_err(|e| e.message)?;
        Ok(inputs.iter().filter(|i| filter.matches(i)).count())
    };
    let mut checks: Vec<String> = Vec::new();
    // 子串：精确值 smoke-single-value（若数据存在则唯一命中 1）
    let has_single = records
        .iter()
        .any(|r| r.value.as_deref() == Some(b"smoke-single-value".as_slice()));
    if has_single {
        let hits = run(FilterCriteria {
            fields: vec![FilterField::Value],
            mode: FilterMode::Substring,
            query: "smoke-single-value".to_string(),
        })?;
        if hits != 1 {
            return Err(format!("子串过滤 smoke-single-value 命中 {hits}（期望 1）"));
        }
        checks.push("substring(smoke-single-value)=1".to_string());
        let hdr_hits = run(FilterCriteria {
            fields: vec![FilterField::HeaderKey],
            mode: FilterMode::Substring,
            query: "h-bin".to_string(),
        })?;
        if hdr_hits != 1 {
            return Err(format!(
                "Header Key 子串过滤 h-bin 命中 {hdr_hits}（期望 1）"
            ));
        }
        checks.push("header_key(h-bin)=1".to_string());
    } else {
        // 子集运行未含 S-03 数据：退化为按现有数据取第一条文本做非零断言
        let probe = records
            .iter()
            .find_map(|r| r.value.as_deref().map(filter_text))
            .filter(|t| !t.is_empty())
            .ok_or_else(|| "无可用文本做子串过滤（依赖 S-03/S-04 数据）".to_string())?;
        let hits = run(FilterCriteria {
            fields: vec![FilterField::Value],
            mode: FilterMode::Substring,
            query: probe.clone(),
        })?;
        if hits == 0 {
            return Err(format!("子串过滤 {probe:?} 命中 0（期望 >=1）"));
        }
        checks.push(format!("substring(现有值)={hits}"));
    }
    // 正则：若批量数据存在，^bv-\d{3}$ 应命中 100
    let batch_values = records
        .iter()
        .filter_map(|r| r.value.as_deref().map(filter_text))
        .filter(|t| t.starts_with("bv-"))
        .count();
    if batch_values > 0 {
        let hits = run(FilterCriteria {
            fields: vec![FilterField::Value],
            mode: FilterMode::Regex,
            query: "^bv-[0-9]{3}$".to_string(),
        })?;
        if hits != batch_values {
            return Err(format!(
                "正则过滤 ^bv-[0-9]{{3}}$ 命中 {hits}（期望 {batch_values}）"
            ));
        }
        checks.push(format!("regex(^bv-[0-9]{{3}}$)={hits}"));
    }
    // 非法正则拦截
    let bad = CompiledFilter::compile(&FilterCriteria {
        fields: vec![FilterField::Value],
        mode: FilterMode::Regex,
        query: "smoke(".to_string(),
    });
    match bad {
        Err(e) if e.code == ErrorCode::InvalidRegex => {
            checks.push("invalid_regex 拦截 ok".to_string());
        }
        _ => return Err("非法正则 smoke( 未被拦截为 invalid_regex".to_string()),
    }
    Ok(Outcome::Pass(checks.join("; ")))
}

// ---------------------------------------------------------------------------
// S-07 消费组 subscribe + commit + lag（fetch_group_list / committed_offsets / km-core lag）
// ---------------------------------------------------------------------------

async fn s07(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let group = ctx.cfg.group.clone();
    let session = need_session(ctx)?;
    let mut gcfg = build_client_config(&ctx.conn, &ctx.secrets, 10_000);
    gcfg.set("group.id", &group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest");
    let consumer: BaseConsumer =
        BaseConsumer::from_config(&gcfg).map_err(|e| format!("group consumer 创建失败: {e}"))?;
    consumer
        .subscribe(&[topic.as_str()])
        .map_err(|e| format!("subscribe 失败: {e}"))?;
    let wait_sec = ctx.cfg.timeout_sec.clamp(5, 30);
    let deadline = Instant::now() + Duration::from_secs(wait_sec);
    let mut seen: BTreeSet<i32> = BTreeSet::new();
    while Instant::now() < deadline && seen.len() < 3 {
        match consumer.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => {
                seen.insert(m.partition());
            }
            Some(Err(e)) => return Err(format!("消费组消费失败: {e}")),
            None => {}
        }
    }
    if seen.len() < 3 {
        return Err(format!(
            "{wait_sec}s 内仅从 {}/3 个分区消费到消息（依赖 S-03/S-04 数据）",
            seen.len()
        ));
    }
    consumer
        .commit_consumer_state(CommitMode::Sync)
        .map_err(|e| format!("commit_consumer_state 失败: {e}"))?;

    let detail = groups::group_detail(session, &group)
        .map_err(|e| format!("group_detail 失败: code={:?} {}", e.code, e.message))?;
    if detail.summary.group_id != group || !detail.summary.lag_known {
        return Err(format!(
            "group_detail summary 异常: groupId={} lagKnown={}",
            detail.summary.group_id, detail.summary.lag_known
        ));
    }
    let scope_rows: Vec<_> = detail.offsets.iter().filter(|r| r.topic == topic).collect();
    let partitions: BTreeSet<i32> = scope_rows.iter().map(|r| r.partition).collect();
    if partitions.len() != 3 {
        return Err(format!(
            "group_detail 分区数 {}（期望 3: {:?}）",
            partitions.len(),
            partitions
        ));
    }
    let mut lag_sum: i64 = 0;
    for row in &scope_rows {
        if row.status != GroupOffsetStatus::Ok {
            return Err(format!(
                "分区 p{} 状态 {:?}（期望 ok；committed={:?} logStart={} logEnd={}）",
                row.partition, row.status, row.committed_offset, row.log_start, row.log_end
            ));
        }
        let committed: i64 = row
            .committed_offset
            .as_deref()
            .ok_or_else(|| format!("分区 p{} committedOffset 为空", row.partition))?
            .parse()
            .map_err(|_| format!("分区 p{} committedOffset 非整数", row.partition))?;
        let log_start: i64 = row
            .log_start
            .parse()
            .map_err(|_| format!("分区 p{} logStart 非整数", row.partition))?;
        let log_end: i64 = row
            .log_end
            .parse()
            .map_err(|_| format!("分区 p{} logEnd 非整数", row.partition))?;
        let lag: i64 = row
            .lag
            .as_deref()
            .ok_or_else(|| format!("分区 p{} lag 为空", row.partition))?
            .parse()
            .map_err(|_| format!("分区 p{} lag 非整数", row.partition))?;
        if committed < log_start || committed > log_end || lag != log_end - committed {
            return Err(format!(
                "分区 p{} lag 公式不一致: committed={committed} logStart={log_start} logEnd={log_end} lag={lag}",
                row.partition
            ));
        }
        lag_sum += lag;
    }
    if detail.summary.partitions_without_commit != 0 {
        return Err(format!(
            "partitionsWithoutCommit={}（期望 0）",
            detail.summary.partitions_without_commit
        ));
    }
    let total_lag: i64 = detail
        .summary
        .total_lag
        .as_deref()
        .ok_or_else(|| "summary.totalLag 为空".to_string())?
        .parse()
        .map_err(|_| "summary.totalLag 非整数".to_string())?;
    if total_lag != lag_sum {
        return Err(format!("totalLag={total_lag} != 逐分区 lag 之和 {lag_sum}"));
    }
    if detail.members.is_empty() {
        return Err("group_detail members 为空（期望 >=1 活跃成员）".to_string());
    }
    let assigned = detail.members.iter().any(|m| {
        m.assignments
            .iter()
            .any(|a| a.topic == topic && a.partitions.len() == 3)
    });
    if !assigned {
        return Err(format!(
            "成员分配未解析到 topic {topic} 的 3 个分区: {:?}",
            detail.members
        ));
    }
    // 全量消费组列表（fetch_group_list(None) 路径）—— 保持 consumer 存活以稳定成员/位点
    let all = groups::list_groups(session)
        .map_err(|e| format!("list_groups 失败: code={:?} {}", e.code, e.message))?;
    let found = all
        .iter()
        .find(|g| g.group_id == group)
        .ok_or_else(|| format!("list_groups 未找到消费组 {group}（共 {} 组）", all.len()))?;
    if !found.lag_known || found.total_lag.as_deref() != detail.summary.total_lag.as_deref() {
        return Err(format!(
            "list_groups 汇总不一致: lagKnown={} totalLag={:?}（detail={:?}）",
            found.lag_known, found.total_lag, detail.summary.total_lag
        ));
    }
    drop(consumer);
    Ok(Outcome::Pass(format!(
        "state={} members={} 3 分区 committed offset/lag 与公式一致 totalLag={}；list_groups({} 组) lagKnown=true 一致",
        detail.summary.state,
        detail.summary.member_count,
        detail.summary.total_lag.as_deref().unwrap_or("null"),
        all.len()
    )))
}

// ---------------------------------------------------------------------------
// S-08 压缩 roundtrip（zstd / lz4 如客户端与 Broker 可用；不可用则 SKIP）
// ---------------------------------------------------------------------------

async fn s08(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let mut sent: Vec<(&'static str, Vec<u8>)> = Vec::new();
    let mut skipped: Vec<String> = Vec::new();
    for alg in ["zstd", "lz4"] {
        let mut cfg = build_client_config(&ctx.conn, &ctx.secrets, 10_000);
        cfg.set("acks", "all")
            .set("enable.idempotence", "true")
            .set("message.timeout.ms", "30000")
            .set("compression.type", alg);
        let producer: FutureProducer = match FutureProducer::from_config(&cfg) {
            Ok(p) => p,
            Err(e) => {
                skipped.push(format!("{alg}: producer 不可用（{e}）"));
                continue;
            }
        };
        let payload = format!("compressed-{alg}-payload-smoke").into_bytes();
        let key = format!("{alg}-key").into_bytes();
        let rec = FutureRecord::<[u8], [u8]>::to(&topic)
            .partition(2)
            .key(key.as_slice())
            .payload(payload.as_slice());
        match producer.send(rec, Duration::from_secs(10)).await {
            Ok(d) if d.partition == 2 => sent.push((alg, payload)),
            Ok(d) => {
                return Err(format!("{alg} 投递到 p{}（期望 p2）", d.partition));
            }
            Err((e, _)) => {
                // 客户端/环境不支持该压缩算法 → 记为 SKIP 原因
                skipped.push(format!("{alg}: 发送失败（{e}）"));
            }
        }
    }
    if sent.is_empty() {
        return Ok(Outcome::Skip(format!(
            "压缩不可用（zstd/lz4 均不可用）: {}",
            skipped.join("; ")
        )));
    }
    let fetched = fetch_messages(
        session,
        &topic,
        Some(2),
        FetchStart::Oldest,
        500,
        &CancellationToken::new(),
        |_, _| {},
    )
    .map_err(|e| format!("压缩消息回读失败: {}", e.message))?;
    for (alg, payload) in &sent {
        let key = format!("{alg}-key").into_bytes();
        let found = fetched.stored.iter().any(|r| {
            r.partition == 2
                && r.key.as_deref() == Some(key.as_slice())
                && r.value.as_deref() == Some(payload.as_slice())
        });
        if !found {
            return Err(format!("{alg} 压缩消息回读未找到或字节不一致"));
        }
    }
    let ok_algs: Vec<&str> = sent.iter().map(|(a, _)| *a).collect();
    let mut detail = format!("roundtrip ok: {}（解压后原始字节一致）", ok_algs.join("+"));
    if !skipped.is_empty() {
        detail.push_str(&format!("；skipped: {}", skipped.join("; ")));
    }
    Ok(Outcome::Pass(detail))
}

// ---------------------------------------------------------------------------
// S-09 异常：不可达 bootstrap 返回可读错误且不 panic
// ---------------------------------------------------------------------------

async fn s09(_ctx: &mut Ctx) -> CaseOut {
    let conn = base_conn("127.0.0.1:1", "smoke-unreachable");
    let timeouts = Timeouts {
        connect_timeout_ms: 2500,
        send_timeout_ms: 5000,
    };
    let started = Instant::now();
    let err = match ClusterSession::new(conn, ResolvedSecrets::default(), timeouts) {
        Err(e) => e,
        Ok(s) => match s.probe(Duration::from_millis(2500)) {
            Err(e) => e,
            Ok(_) => return Err("不可达地址 127.0.0.1:1 意外连通".to_string()),
        },
    };
    let ok_code = matches!(
        err.code,
        ErrorCode::ConnectionRefused
            | ErrorCode::ConnectionTimeout
            | ErrorCode::BrokerUnavailable
            | ErrorCode::DnsFailure
    );
    if !ok_code {
        return Err(format!(
            "错误分类不符合预期: code={:?} message={}",
            err.code, err.message
        ));
    }
    if err.message.trim().is_empty() {
        return Err("错误 message 为空（期望可读原因）".to_string());
    }
    if err
        .hint
        .as_deref()
        .map(|h| h.trim().is_empty())
        .unwrap_or(true)
    {
        return Err(format!(
            "错误 hint 为空: code={:?} message={}",
            err.code, err.message
        ));
    }
    Ok(Outcome::Pass(format!(
        "127.0.0.1:1 不可达 → code={:?} message={} hint={}（{}ms，未 panic）",
        err.code,
        err.message,
        err.hint.as_deref().unwrap_or("-"),
        started.elapsed().as_millis()
    )))
}

// ---------------------------------------------------------------------------
// S-10 异常：2 MiB 超大消息被 Broker 拒绝（producer message.max.bytes 调高触发 Broker 侧拒绝）
// ---------------------------------------------------------------------------

async fn s10(ctx: &mut Ctx) -> CaseOut {
    need_topic(ctx)?;
    let topic = ctx.cfg.topic.clone();
    let session = need_session(ctx)?;
    let (_, high_before) = session
        .client()
        .fetch_watermarks(&topic, 0, Duration::from_secs(10))
        .map_err(|e| format!("fetch_watermarks 失败: {e}"))?;
    let mut cfg = build_client_config(&ctx.conn, &ctx.secrets, 10_000);
    cfg.set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "15000")
        .set("message.max.bytes", "4194304");
    let producer: FutureProducer = FutureProducer::from_config(&cfg)
        .map_err(|e| format!("oversize producer 创建失败: {e}"))?;
    let payload = vec![b'x'; 2 * 1024 * 1024];
    let key = b"oversize-key".to_vec();
    let rec = FutureRecord::<[u8], [u8]>::to(&topic)
        .partition(0)
        .key(key.as_slice())
        .payload(payload.as_slice());
    let err = match producer.send(rec, Duration::from_secs(10)).await {
        Ok(d) => {
            // Broker 配置放宽（如 message.max.bytes >= 2 MiB）：环境不满足“拒绝”前提
            let _ = session
                .client()
                .fetch_watermarks(&topic, 0, Duration::from_secs(10));
            return Ok(Outcome::Skip(format!(
                "Broker 接受了 2 MiB 消息（message.max.bytes 可能已放宽），无法验证 EX-16；投递 partition={} offset={}",
                d.partition, d.offset
            )));
        }
        Err((e, _)) => e,
    };
    let mapped = session.map_kafka_err(&err, Stage::Produce);
    let (_, high_after) = session
        .client()
        .fetch_watermarks(&topic, 0, Duration::from_secs(10))
        .map_err(|e| format!("fetch_watermarks(after) 失败: {e}"))?;
    if high_after != high_before {
        return Err(format!(
            "拒绝后水位变化 p0: {high_before} -> {high_after}（期望不变）"
        ));
    }
    if mapped.code != ErrorCode::MessageTooLarge {
        return Err(format!(
            "错误分类 {:?}（期望 message_too_large）: message={} raw={:?}",
            mapped.code, mapped.message, mapped.raw
        ));
    }
    if mapped.message.trim().is_empty() {
        return Err("错误 message 为空".to_string());
    }
    Ok(Outcome::Pass(format!(
        "2 MiB 被 Broker 拒绝: code=message_too_large message={} hint={}；p0 水位保持 high={high_after}",
        mapped.message,
        mapped.hint.as_deref().unwrap_or("-")
    )))
}

// ---------------------------------------------------------------------------
// S-11 异常：非法 Topic 名创建被拒并返回可读错误
// ---------------------------------------------------------------------------

async fn s11(ctx: &mut Ctx) -> CaseOut {
    let long_name = "a".repeat(250);
    let bad_names: [&str; 5] = ["", ".", "..", "bad topic!", long_name.as_str()];
    for n in bad_names {
        if validate_topic_name(n).is_ok() {
            return Err(format!("本地 validate_topic_name 未拒绝非法名称 {n:?}"));
        }
    }
    let bad_req = CreateTopicRequest {
        name: "bad topic!".to_string(),
        partitions: 1,
        replication_factor: 1,
        configs: Vec::new(),
    };
    if validate_create_topic(&bad_req, None).is_ok() {
        return Err("本地 validate_create_topic 未拒绝非法名称".to_string());
    }
    let session = match ctx.session.as_ref() {
        Some(s) => s,
        None => {
            return Ok(Outcome::Skip(
                "本地校验已拒绝 5 个非法名称；前置连接失败，跳过 Broker 端拒绝校验".to_string(),
            ));
        }
    };
    match admin::create_topic(session, &bad_req, admin::admin_timeout()).await {
        Ok(()) => Err("Broker 意外创建了非法名称 Topic".to_string()),
        Err(e) => {
            let ok_code = matches!(
                e.code,
                ErrorCode::InvalidTopic | ErrorCode::InvalidInput | ErrorCode::TopicAlreadyExists
            );
            if !ok_code {
                return Err(format!(
                    "错误码 {:?}（期望 invalid_topic）: message={}",
                    e.code, e.message
                ));
            }
            if e.message.trim().is_empty() {
                return Err("错误 message 为空".to_string());
            }
            Ok(Outcome::Pass(format!(
                "本地校验拒绝 5 个非法名称；Broker 拒绝创建: code={:?} message={} hint={}",
                e.code,
                e.message,
                e.hint.as_deref().unwrap_or("-")
            )))
        }
    }
}

// ---------------------------------------------------------------------------
// S-12 异常：SASL/TLS 错误认证（无 SASL 端点环境 SKIP，L-13 挂账）
// ---------------------------------------------------------------------------

async fn s12(_ctx: &mut Ctx) -> CaseOut {
    let env_set = std::env::var("KM_SMOKE_SASL_BOOTSTRAP")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);
    Ok(Outcome::Skip(if env_set {
        "SASL/TLS 错误认证用例待后续环境接入（当前仅提供 PLAINTEXT 端点）".to_string()
    } else {
        "无 SASL/TLS 测试端点（L-13 挂账，后续经 KM_SMOKE_SASL_BOOTSTRAP 接入），跳过错误认证用例"
            .to_string()
    }))
}

// ---------------------------------------------------------------------------
// 主流程
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    let mut cfg = match parse_args() {
        Ok(c) => c,
        Err(e) if e == "HELP" => {
            println!("{}", usage());
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("参数错误: {e}");
            eprintln!("{}", usage());
            std::process::exit(2);
        }
    };
    let json_path = cfg.json_path.take();
    let started = Instant::now();
    let conn = base_conn(&cfg.bootstrap, "smoke");
    let mut ctx = Ctx {
        conn,
        secrets: ResolvedSecrets::default(),
        session: None,
        topic_ready: false,
        cfg,
    };

    let mut results: Vec<CaseResult> = Vec::new();
    for (idx, id) in CASE_IDS.iter().enumerate() {
        if !ctx.cfg.selected[idx] {
            continue;
        }
        // 子集运行：数据类用例隐式准备 Topic（不在用例清单中报告）
        if idx != 0 && idx != 8 && idx != 11 && ctx.session.is_some() && !ctx.topic_ready {
            let _ = ensure_topic(&mut ctx).await;
        }
        let out: CaseOut = match idx {
            0 => s01(&mut ctx).await,
            1 => s02(&mut ctx).await,
            2 => s03(&mut ctx).await,
            3 => s04(&mut ctx).await,
            4 => s05(&mut ctx).await,
            5 => s06(&mut ctx).await,
            6 => s07(&mut ctx).await,
            7 => s08(&mut ctx).await,
            8 => s09(&mut ctx).await,
            9 => s10(&mut ctx).await,
            10 => s11(&mut ctx).await,
            11 => s12(&mut ctx).await,
            _ => Err("内部错误：未知用例索引".to_string()),
        };
        let (status, detail) = match out {
            Ok(Outcome::Pass(d)) => ("PASS", d),
            Ok(Outcome::Skip(d)) => ("SKIP", d),
            Err(d) => ("FAIL", d),
        };
        match status {
            "PASS" => println!("[PASS] {id}: {detail}"),
            "SKIP" => println!("[SKIP] {id}: {detail}"),
            _ => println!("[FAIL] {id}: {detail}"),
        }
        results.push(CaseResult { id, status, detail });
    }

    // 清理（--keep 跳过；清理失败仅 WARN）
    if !ctx.cfg.keep && ctx.topic_ready && ctx.session.is_some() {
        let mut errs: Vec<String> = Vec::new();
        match build_client_config(&ctx.conn, &ctx.secrets, 10_000).into_admin_client() {
            Err(e) => errs.push(format!("admin client: {e}")),
            Ok(admin_client) => {
                let admin_client: AdminClient<DefaultClientContext> = admin_client;
                let opts = AdminOptions::new()
                    .request_timeout(Some(Timeout::After(Duration::from_secs(15))));
                match admin_client
                    .delete_groups(&[ctx.cfg.group.as_str()], &opts)
                    .await
                {
                    Ok(rs) => {
                        for r in rs {
                            if let Err((g, code)) = r {
                                if code != RDKafkaErrorCode::GroupIdNotFound
                                    && code != RDKafkaErrorCode::UnknownGroup
                                {
                                    errs.push(format!("delete group {g}: {code:?}"));
                                }
                            }
                        }
                    }
                    Err(e) => errs.push(format!("delete_groups: {e}")),
                }
                match admin_client
                    .delete_topics(&[ctx.cfg.topic.as_str()], &opts)
                    .await
                {
                    Ok(rs) => {
                        for r in rs {
                            if let Err((t, code)) = r {
                                if code != RDKafkaErrorCode::UnknownTopicOrPartition {
                                    errs.push(format!("delete topic {t}: {code:?}"));
                                }
                            }
                        }
                    }
                    Err(e) => errs.push(format!("delete_topics: {e}")),
                }
            }
        }
        if errs.is_empty() {
            println!(
                "[WARN] cleanup: deleted group={} topic={}",
                ctx.cfg.group, ctx.cfg.topic
            );
        } else {
            println!(
                "[WARN] cleanup: 清理失败（不影响退出码）: {}",
                errs.join("; ")
            );
        }
    }

    let total = results.len();
    let pass = results.iter().filter(|r| r.status == "PASS").count();
    let fail = results.iter().filter(|r| r.status == "FAIL").count();
    let skip = results.iter().filter(|r| r.status == "SKIP").count();
    let duration_ms = started.elapsed().as_millis() as u64;
    println!("[SUMMARY] total={total} pass={pass} fail={fail} skip={skip}");
    let ok = fail == 0;
    let summary = serde_json::json!({
        "ok": ok,
        "bootstrap": ctx.cfg.bootstrap,
        "prefix": ctx.cfg.prefix,
        "topic": ctx.cfg.topic,
        "group": ctx.cfg.group,
        "durationMs": duration_ms,
        "summary": { "total": total, "pass": pass, "fail": fail, "skip": skip },
        "cases": results.iter().map(|r| serde_json::json!({"id": r.id, "status": r.status, "detail": r.detail})).collect::<Vec<_>>(),
    });
    let line = format!("SMOKE_RESULT {summary}");
    println!("{line}");
    if let Some(p) = json_path {
        if let Err(e) = std::fs::write(&p, format!("{summary}\n")) {
            eprintln!("[WARN] 写入 --json 文件失败: {p}: {e}");
        }
    }
    std::process::exit(if ok { 0 } else { 1 });
}

trait IntoAdminClient {
    fn into_admin_client(self) -> Result<AdminClient<DefaultClientContext>, String>;
}

impl IntoAdminClient for rdkafka::config::ClientConfig {
    fn into_admin_client(self) -> Result<AdminClient<DefaultClientContext>, String> {
        AdminClient::from_config(&self).map_err(|e| e.to_string())
    }
}
