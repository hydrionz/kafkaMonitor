//! 水位批量查询（并发 ≤ 16，02 §8.2 / §9.1 CONCURRENCY_CAP）。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use km_core::constants::CONCURRENCY_CAP;
use rdkafka::client::{Client, DefaultClientContext};
use rdkafka::error::KafkaError;

pub fn fetch_watermarks_batch(
    client: &Client<DefaultClientContext>,
    targets: &[(String, i32)],
    timeout: Duration,
) -> Vec<Result<(i64, i64), KafkaError>> {
    if targets.is_empty() {
        return Vec::new();
    }
    let results: Vec<Mutex<Option<Result<(i64, i64), KafkaError>>>> =
        (0..targets.len()).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let workers = CONCURRENCY_CAP.min(targets.len()).max(1);
    let run = || loop {
        let i = next.fetch_add(1, Ordering::SeqCst);
        if i >= targets.len() {
            break;
        }
        let (topic, partition) = &targets[i];
        let r = client.fetch_watermarks(topic, *partition, timeout);
        if let Ok(mut slot) = results[i].lock() {
            *slot = Some(r);
        }
    };
    if workers <= 1 {
        run();
    } else {
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(run);
            }
        });
    }
    results
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .ok()
                .and_then(|v| v)
                .unwrap_or(Err(KafkaError::Canceled))
        })
        .collect()
}
