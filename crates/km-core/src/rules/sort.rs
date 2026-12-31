//! 表头排序（OPT-03 / 02 v1.3 §8.4）：对给定索引集合按列排序并去重（纯函数）。
//! - partition / offset / timestamp：数值序（offset 为 i64，绝非字符串字典序）
//! - key / value：null 小于任何非 null；非 null 按自动模式文本 UTF-8 字典序
//! - headers：摘要文本（`key=自动模式值`，`;` 连接，null 值记 `key=null`，无 headers 为 ""）
//! - 主键相等按 (partition 升序, offset 升序) 兜底；desc=true 反转整个比较链（含兜底）

use std::cmp::Ordering;

use crate::model::{SortColumn, StoredRecord};
use crate::rules::content_type::filter_text;

enum SortKey {
    Num(i64),
    /// None = null（小于任何 Some）
    Text(Option<String>),
}

fn headers_summary(rec: &StoredRecord) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(rec.headers.len());
    for h in &rec.headers {
        match &h.value {
            None => parts.push(format!("{}=null", h.key)),
            Some(bytes) => parts.push(format!("{}={}", h.key, filter_text(bytes))),
        }
    }
    parts.join(";")
}

fn sort_key_of(rec: &StoredRecord, column: SortColumn) -> SortKey {
    match column {
        SortColumn::Partition => SortKey::Num(i64::from(rec.partition)),
        SortColumn::Offset => SortKey::Num(rec.offset),
        SortColumn::Timestamp => SortKey::Num(rec.timestamp_ms),
        SortColumn::Key => SortKey::Text(rec.key.as_deref().map(filter_text)),
        SortColumn::Value => SortKey::Text(rec.value.as_deref().map(filter_text)),
        SortColumn::Headers => SortKey::Text(Some(headers_summary(rec))),
    }
}

fn cmp_keys(a: &SortKey, b: &SortKey) -> Ordering {
    match (a, b) {
        (SortKey::Num(x), SortKey::Num(y)) => x.cmp(y),
        (SortKey::Text(x), SortKey::Text(y)) => match (x, y) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(sx), Some(sy)) => sx.cmp(sy),
        },
        _ => Ordering::Equal,
    }
}

/// 对 `indices` 去重后按 `column`/`desc` 排序，返回完整顺序的 dataset 索引。
/// 调用方需保证 `indices` 每项 `< records.len()`。
pub fn sort_indices(
    records: &[StoredRecord],
    indices: &[u32],
    column: SortColumn,
    desc: bool,
) -> Vec<u32> {
    let mut unique: Vec<u32> = indices.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let keys: Vec<SortKey> = unique
        .iter()
        .map(|&i| sort_key_of(&records[i as usize], column))
        .collect();
    let mut order: Vec<usize> = (0..unique.len()).collect();
    order.sort_by(|&a, &b| {
        let ra = &records[unique[a] as usize];
        let rb = &records[unique[b] as usize];
        let primary = cmp_keys(&keys[a], &keys[b]);
        let fallback = ra
            .partition
            .cmp(&rb.partition)
            .then_with(|| ra.offset.cmp(&rb.offset));
        let ord = primary.then(fallback);
        if desc {
            ord.reverse()
        } else {
            ord
        }
    });
    order.into_iter().map(|i| unique[i]).collect()
}
