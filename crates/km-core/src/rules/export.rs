//! 多选导出纯格式编码（OPT-04 / 02 v1.3 §8.4）：KMB1 原样字节包、CSV、JSON。
//! 字段编码三格式统一：`null`（字段为 null，data 为空串）/ `text`（自动模式可打印 UTF-8 文本）/
//! `hex`（其余情况，大写十六进制无分隔符）。UTF-8 无 BOM；流式逐条写入，不整包进内存。

use std::io::{self, Write};

use serde::Serialize;

use crate::model::{StoredRecord, TimestampType};
use crate::rules::content_type::{auto_text, hex_encode_compact};

const KMB1_MAGIC: &[u8; 4] = b"KMB1";
const CSV_HEADER: &[u8] =
    b"partition,offset,timestampMs,timestampType,keyEncoding,key,valueEncoding,value,headers\r\n";

/// 导出字段编码：返回 (encoding, data)。
pub fn encoding_and_data(bytes: Option<&[u8]>) -> (&'static str, String) {
    match bytes {
        None => ("null", String::new()),
        Some(b) => match auto_text(b) {
            Some(text) => ("text", text),
            None => ("hex", hex_encode_compact(b)),
        },
    }
}

fn timestamp_type_name(t: TimestampType) -> &'static str {
    match t {
        TimestampType::Create => "create",
        TimestampType::Append => "append",
        TimestampType::Unknown => "unknown",
    }
}

fn timestamp_type_code(t: TimestampType) -> u8 {
    match t {
        TimestampType::Create => 0,
        TimestampType::Append => 1,
        TimestampType::Unknown => 2,
    }
}

fn io_overflow(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{what} 长度超出导出上限"),
    )
}

// ---------------------------------------------------------------------------
// raw_bundle（KMB1，所有整数大端）
// ---------------------------------------------------------------------------

pub fn write_kmb1_header(w: &mut impl Write, record_count: u32) -> io::Result<()> {
    w.write_all(KMB1_MAGIC)?;
    w.write_all(&record_count.to_be_bytes())
}

pub fn write_kmb1_record(w: &mut impl Write, rec: &StoredRecord) -> io::Result<()> {
    w.write_all(&rec.partition.to_be_bytes())?;
    w.write_all(&rec.offset.to_be_bytes())?;
    w.write_all(&rec.timestamp_ms.to_be_bytes())?;
    w.write_all(&[timestamp_type_code(rec.timestamp_type)])?;

    match &rec.key {
        None => w.write_all(&[1u8])?,
        Some(bytes) => {
            let len = i32::try_from(bytes.len()).map_err(|_| io_overflow("Key"))?;
            w.write_all(&[0u8])?;
            w.write_all(&len.to_be_bytes())?;
            w.write_all(bytes)?;
        }
    }
    match &rec.value {
        None => w.write_all(&[1u8])?,
        Some(bytes) => {
            let len = i32::try_from(bytes.len()).map_err(|_| io_overflow("Value"))?;
            w.write_all(&[0u8])?;
            w.write_all(&len.to_be_bytes())?;
            w.write_all(bytes)?;
        }
    }
    let header_count = u16::try_from(rec.headers.len()).map_err(|_| io_overflow("Headers"))?;
    w.write_all(&header_count.to_be_bytes())?;
    for h in &rec.headers {
        let key_bytes = h.key.as_bytes();
        let key_len = i32::try_from(key_bytes.len()).map_err(|_| io_overflow("Header Key"))?;
        w.write_all(&key_len.to_be_bytes())?;
        w.write_all(key_bytes)?;
        match &h.value {
            None => w.write_all(&[1u8])?,
            Some(bytes) => {
                let len = i32::try_from(bytes.len()).map_err(|_| io_overflow("Header Value"))?;
                w.write_all(&[0u8])?;
                w.write_all(&len.to_be_bytes())?;
                w.write_all(bytes)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// csv（RFC 4180 转义，CRLF 行结束；headers 列为紧凑 JSON 数组字符串）
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct FieldJson {
    encoding: &'static str,
    data: String,
}

#[derive(Serialize)]
struct HeaderJson {
    key: String,
    value: FieldJson,
}

#[derive(Serialize)]
struct RecordJson {
    partition: i32,
    offset: String,
    #[serde(rename = "timestampMs")]
    timestamp_ms: i64,
    #[serde(rename = "timestampType")]
    timestamp_type: &'static str,
    key: FieldJson,
    value: FieldJson,
    headers: Vec<HeaderJson>,
}

fn record_json(rec: &StoredRecord) -> RecordJson {
    let (key_enc, key_data) = encoding_and_data(rec.key.as_deref());
    let (value_enc, value_data) = encoding_and_data(rec.value.as_deref());
    let headers: Vec<HeaderJson> = rec
        .headers
        .iter()
        .map(|h| {
            let (enc, data) = encoding_and_data(h.value.as_deref());
            HeaderJson {
                key: h.key.clone(),
                value: FieldJson {
                    encoding: enc,
                    data,
                },
            }
        })
        .collect();
    RecordJson {
        partition: rec.partition,
        offset: rec.offset.to_string(),
        timestamp_ms: rec.timestamp_ms,
        timestamp_type: timestamp_type_name(rec.timestamp_type),
        key: FieldJson {
            encoding: key_enc,
            data: key_data,
        },
        value: FieldJson {
            encoding: value_enc,
            data: value_data,
        },
        headers,
    }
}

fn csv_escape(field: &str) -> String {
    let needs_quote = field.chars().any(|c| matches!(c, '"' | ',' | '\r' | '\n'));
    if !needs_quote {
        return field.to_string();
    }
    let mut out = String::with_capacity(field.len() + 2);
    out.push('"');
    for ch in field.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

pub fn write_csv_header(w: &mut impl Write) -> io::Result<()> {
    w.write_all(CSV_HEADER)
}

pub fn write_csv_record(w: &mut impl Write, rec: &StoredRecord) -> io::Result<()> {
    let (key_enc, key_data) = encoding_and_data(rec.key.as_deref());
    let (value_enc, value_data) = encoding_and_data(rec.value.as_deref());
    let headers = serde_json::to_string(&record_json(rec).headers)
        .map_err(|e| io::Error::other(e.to_string()))?;
    let fields: [String; 9] = [
        rec.partition.to_string(),
        rec.offset.to_string(),
        rec.timestamp_ms.to_string(),
        timestamp_type_name(rec.timestamp_type).to_string(),
        key_enc.to_string(),
        key_data,
        value_enc.to_string(),
        value_data,
        headers,
    ];
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            w.write_all(b",")?;
        }
        w.write_all(csv_escape(f).as_bytes())?;
    }
    w.write_all(b"\r\n")
}

// ---------------------------------------------------------------------------
// json（顶层数组，逐条对象流式写入；offset 为 I64 十进制字符串）
// ---------------------------------------------------------------------------

pub fn write_json_record(w: &mut impl Write, rec: &StoredRecord) -> io::Result<()> {
    serde_json::to_writer(&mut *w, &record_json(rec)).map_err(|e| io::Error::other(e.to_string()))
}
