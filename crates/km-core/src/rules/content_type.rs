//! 自动显示格式判定、预览行与 Hex/文本基础工具（BR-M07、02 §8.3）。

use crate::constants::PREVIEW_MAX_BYTES;
use crate::model::{FieldMode, FieldPreview};

/// 可打印文本判定：C0/C1 控制字符（除 \t \n \r）与 DEL 视为不可打印。
pub fn is_printable_text(s: &str) -> bool {
    for ch in s.chars() {
        let c = ch as u32;
        if c == 0x09 || c == 0x0A || c == 0x0D {
            continue;
        }
        if c < 0x20 || c == 0x7F || (0x80..=0x9F).contains(&c) {
            return false;
        }
    }
    true
}

/// 能完整 UTF-8 解码且可打印 → 文本；否则 None（按 Hex 处理）。
pub fn auto_text(bytes: &[u8]) -> Option<String> {
    match std::str::from_utf8(bytes) {
        Ok(s) if is_printable_text(s) => Some(s.to_string()),
        _ => None,
    }
}

pub fn detect_mode(bytes: &[u8]) -> FieldMode {
    if auto_text(bytes).is_some() {
        FieldMode::Text
    } else {
        FieldMode::Hex
    }
}

/// 两位大写、空格分隔（`3A 1F 00`）。
pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len().saturating_mul(3));
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// 过滤匹配口径（Q-15）：始终按自动模式文本判定（二进制走 Hex 字符串）。
pub fn filter_text(bytes: &[u8]) -> String {
    auto_text(bytes).unwrap_or_else(|| hex_encode(bytes))
}

/// 大写十六进制、无分隔符（导出 hex 编码口径：如 `3A1F00`）。
pub fn hex_encode_compact(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// 发送输入 Hex 解析（BR-S02）：允许空白分隔；去空白后偶数位且仅含 `[0-9a-fA-F]`。
pub fn decode_hex_text(text: &str) -> Result<Vec<u8>, String> {
    let compact: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if compact.len() % 2 != 0 {
        return Err(format!(
            "Hex 需偶数位十六进制字符（当前 {} 位）",
            compact.len()
        ));
    }
    if !compact.iter().all(|b| b.is_ascii_hexdigit()) {
        return Err("Hex 仅允许 0-9 / a-f 字符（去空白后含非法字符）".to_string());
    }
    let mut out = Vec::with_capacity(compact.len() / 2);
    for pair in compact.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16).unwrap_or(0) as u8;
        let lo = (pair[1] as char).to_digit(16).unwrap_or(0) as u8;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

/// v1.3 增补⑤（#35 file_load_text）：UTF-8 文本文件规范化。
/// 非法 UTF-8 → None；剥离文件头 UTF-8 BOM（U+FEFF）；`\r\n` 与 `\r` 规范化为 `\n`。
pub fn normalize_text_file_bytes(bytes: &[u8]) -> Option<String> {
    let bytes = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
    let text = std::str::from_utf8(bytes).ok()?;
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            out.push('\n');
        } else {
            out.push(c);
        }
    }
    Some(out)
}

pub fn preview_field(bytes: Option<&[u8]>) -> FieldPreview {
    preview_field_limited(bytes, PREVIEW_MAX_BYTES)
}

pub fn preview_field_limited(bytes: Option<&[u8]>, max_bytes: usize) -> FieldPreview {
    match bytes {
        None => FieldPreview {
            is_null: true,
            length: 0,
            mode: FieldMode::Text,
            preview: "null".to_string(),
            truncated: false,
        },
        Some(b) => {
            let len = b.len();
            if let Some(text) = auto_text(b) {
                if len > max_bytes {
                    let mut end = max_bytes.min(text.len());
                    while end > 0 && !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    FieldPreview {
                        is_null: false,
                        length: len,
                        mode: FieldMode::Text,
                        preview: format!("{}…", &text[..end]),
                        truncated: true,
                    }
                } else {
                    FieldPreview {
                        is_null: false,
                        length: len,
                        mode: FieldMode::Text,
                        preview: text,
                        truncated: false,
                    }
                }
            } else {
                let truncated = len > max_bytes;
                let n = len.min(max_bytes);
                let h = hex_encode(&b[..n]);
                FieldPreview {
                    is_null: false,
                    length: len,
                    mode: FieldMode::Hex,
                    preview: if truncated { format!("{h} …") } else { h },
                    truncated,
                }
            }
        }
    }
}
