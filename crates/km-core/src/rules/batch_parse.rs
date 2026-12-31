//! 批量发送行解析与校验（BR-S03 / EX-14；02 §8.5）：任一行失败整体不发送。

use crate::constants::BATCH_MAX_LINES;
use crate::error::{ErrorCode, KmError, KmResult};
use crate::model::{BatchMode, BinaryFormat};
use crate::rules::content_type::decode_hex_text;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedBatchLine {
    /// 原文本中的行号（1 起，空行计入行号偏移）
    pub line_no: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub raw: String,
}

fn batch_error(message: String, field: &str, line_no: Option<u32>) -> KmError {
    let mut err = KmError::new(
        ErrorCode::FormatError,
        format!("批量发送校验未通过：{message}"),
    )
    .field(field)
    .hint("任一行校验失败将整体不发送");
    if let Some(no) = line_no {
        err = err.line_no(no);
    }
    err
}

pub fn parse_batch_lines(
    mode: BatchMode,
    delimiter: &str,
    key_format: BinaryFormat,
    value_format: BinaryFormat,
    lines: &str,
) -> KmResult<Vec<ParsedBatchLine>> {
    if delimiter.chars().count() != 1 {
        return Err(batch_error(
            "分隔符必须为单个字符".to_string(),
            "delimiter",
            None,
        ));
    }
    let mut items: Vec<(u32, &str)> = Vec::new();
    for (i, raw_line) in lines.split('\n').enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if line.trim().is_empty() {
            continue;
        }
        items.push(((i + 1) as u32, line));
    }
    if items.is_empty() {
        return Err(batch_error(
            "请输入至少一行内容（空行会被忽略）".to_string(),
            "lines",
            None,
        ));
    }
    if items.len() > BATCH_MAX_LINES {
        return Err(batch_error(
            format!(
                "超过单次上限 10,000 行（当前 {} 行），请分批发送",
                items.len()
            ),
            "lines",
            None,
        ));
    }

    let mut parsed = Vec::with_capacity(items.len());
    for (line_no, line) in items {
        let (key_text, val_text): (&str, &str) = match mode {
            BatchMode::KeyValue => match line.find(delimiter) {
                Some(idx) => (&line[..idx], &line[idx + delimiter.len()..]),
                None => {
                    return Err(batch_error(
                        format!(
                            "第 {line_no} 行：未找到分隔符「{delimiter}」（Key+Value 模式需要 key{delimiter}value）"
                        ),
                        "line",
                        Some(line_no),
                    ));
                }
            },
            BatchMode::KeyOnly => (line, ""),
            BatchMode::ValueOnly => ("", line),
        };

        let key = match key_format {
            BinaryFormat::String => key_text.as_bytes().to_vec(),
            BinaryFormat::Hex => decode_hex_text(key_text).map_err(|reason| {
                batch_error(
                    format!("第 {line_no} 行 Key：{reason}"),
                    "key",
                    Some(line_no),
                )
            })?,
            BinaryFormat::File => {
                return Err(batch_error(
                    format!("第 {line_no} 行 Key：不支持文件来源"),
                    "key",
                    Some(line_no),
                ));
            }
        };
        let value = match value_format {
            BinaryFormat::String => val_text.as_bytes().to_vec(),
            BinaryFormat::Hex => decode_hex_text(val_text).map_err(|reason| {
                batch_error(
                    format!("第 {line_no} 行 Value：{reason}"),
                    "value",
                    Some(line_no),
                )
            })?,
            BinaryFormat::File => {
                return Err(batch_error(
                    format!("第 {line_no} 行 Value：不支持文件来源"),
                    "value",
                    Some(line_no),
                ));
            }
        };
        parsed.push(ParsedBatchLine {
            line_no,
            key,
            value,
            raw: line.to_string(),
        });
    }
    Ok(parsed)
}
