//! 发送输入解析：String → UTF-8 字节；Hex → 校验并解码；isNull → Kafka null。

use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::model::{BinaryFormat, BinaryInput};
use km_core::rules::content_type::decode_hex_text;

/// 校验失败不会向 Kafka 发送任何消息（EX-14）。
pub fn parse_binary_input(
    input: &BinaryInput,
    field: &str,
    label: &str,
) -> KmResult<Option<Vec<u8>>> {
    if input.is_null {
        return Ok(None);
    }
    match input.format {
        BinaryFormat::String => Ok(Some(input.text.as_bytes().to_vec())),
        BinaryFormat::Hex => decode_hex_text(&input.text).map(Some).map_err(|reason| {
            KmError::new(ErrorCode::FormatError, format!("{label}：{reason}"))
                .field(field)
                .hint("请修正后重试；校验失败不会向 Kafka 发送任何消息")
        }),
        BinaryFormat::File => Err(KmError::invalid_input(format!("{label}：不支持文件来源"))
            .field(field)
            .hint("文件来源仅支持单条模式的 Key / Value；Headers 与批量模式请使用 String 或 Hex")),
    }
}
