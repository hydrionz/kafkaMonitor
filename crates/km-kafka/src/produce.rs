//! 消息发送（02 §8.5）：默认 acks=all + enable.idempotence=true + message.timeout.ms=sendTimeoutMs + linger.ms=5。

use std::time::{Duration, Instant};

use km_core::constants::PROGRESS_THROTTLE_MS;
use km_core::error::{KmError, KmResult};
use km_core::model::SendResult;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureRecord};

use crate::error_map::Stage;
use crate::session::ClusterSession;

pub struct PreparedHeader {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

pub struct PreparedRecord {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<PreparedHeader>,
}

/// 单条发送：投递失败放在 `Ok(SendResult { ok: false, error })`（SEND-06 / EX-16/17）。
pub async fn send_single(
    session: &ClusterSession,
    topic: &str,
    partition: Option<i32>,
    rec: PreparedRecord,
) -> KmResult<SendResult> {
    let producer = session.producer()?;
    let mut record = FutureRecord::<[u8], [u8]>::to(topic);
    if let Some(p) = partition {
        record = record.partition(p);
    }
    if let Some(k) = rec.key.as_deref() {
        record = record.key(k);
    }
    if let Some(v) = rec.value.as_deref() {
        record = record.payload(v);
    }
    if !rec.headers.is_empty() {
        let mut hs = OwnedHeaders::new_with_capacity(rec.headers.len());
        for h in &rec.headers {
            hs = hs.insert(Header {
                key: h.key.as_str(),
                value: h.value.as_deref(),
            });
        }
        record = record.headers(hs);
    }
    match producer.send(record, Duration::from_secs(5)).await {
        Ok(d) => Ok(SendResult {
            ok: true,
            partition: Some(d.partition),
            offset: Some(d.offset.to_string()),
            timestamp_ms: d.timestamp.to_millis(),
            error: None,
        }),
        Err((e, _)) => {
            let err = session.map_kafka_err(&e, Stage::Produce);
            Ok(SendResult {
                ok: false,
                partition: None,
                offset: None,
                timestamp_ms: None,
                error: Some(err),
            })
        }
    }
}

#[derive(Debug, Clone)]
pub struct BatchLineInput {
    pub line_no: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct BatchLineOutcome {
    pub line_no: u32,
    /// 成功：(partition, offset, timestampMs)
    pub result: Result<(i32, i64, Option<i64>), KmError>,
}

/// 批量发送：先全部入队（`send_result`），再逐条 await delivery report；进度 ≥100 ms 节流、结束补一次。
pub async fn send_batch_lines(
    session: &ClusterSession,
    topic: &str,
    partition: Option<i32>,
    lines: &[BatchLineInput],
    mut on_progress: impl FnMut(u64, u64),
) -> Vec<BatchLineOutcome> {
    let n = lines.len();
    let total = n as u64;
    let mut results: Vec<Option<Result<(i32, i64, Option<i64>), KmError>>> =
        (0..n).map(|_| None).collect();
    let producer = match session.producer() {
        Ok(p) => p,
        Err(e) => {
            return lines
                .iter()
                .map(|l| BatchLineOutcome {
                    line_no: l.line_no,
                    result: Err(e.clone()),
                })
                .collect();
        }
    };
    let mut pending: Vec<(usize, DeliveryFuture)> = Vec::with_capacity(n);
    let mut done: u64 = 0;
    let mut last_emit = Instant::now();
    for (i, l) in lines.iter().enumerate() {
        let mut record = FutureRecord::<[u8], [u8]>::to(topic);
        if let Some(p) = partition {
            record = record.partition(p);
        }
        record = record.key(l.key.as_slice()).payload(l.value.as_slice());
        match producer.send_result(record) {
            Ok(fut) => pending.push((i, fut)),
            Err((e, _)) => {
                results[i] = Some(Err(session.map_kafka_err(&e, Stage::Produce)));
                done += 1;
                if last_emit.elapsed() >= Duration::from_millis(PROGRESS_THROTTLE_MS) {
                    on_progress(done, total);
                    last_emit = Instant::now();
                }
            }
        }
    }
    for (i, fut) in pending {
        let outcome = match fut.await {
            Ok(Ok(d)) => Ok((d.partition, d.offset, d.timestamp.to_millis())),
            Ok(Err((e, _))) => Err(session.map_kafka_err(&e, Stage::Produce)),
            Err(_) => Err(KmError::unknown("投递结果丢失（生产者已关闭）")
                .retryable()
                .hint("可点击「重试失败项」重发该行")),
        };
        results[i] = Some(outcome);
        done += 1;
        if last_emit.elapsed() >= Duration::from_millis(PROGRESS_THROTTLE_MS) {
            on_progress(done, total);
            last_emit = Instant::now();
        }
    }
    if total > 0 {
        on_progress(total, total);
    }
    lines
        .iter()
        .enumerate()
        .map(|(i, l)| BatchLineOutcome {
            line_no: l.line_no,
            result: results[i]
                .take()
                .unwrap_or_else(|| Err(KmError::unknown("投递结果缺失").retryable())),
        })
        .collect()
}
