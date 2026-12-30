//! 自动显示格式识别（BR-M07）：规则实现集中在 `km-core::rules::content_type`。

pub use km_core::rules::content_type::{
    auto_text, detect_mode, filter_text, is_printable_text, preview_field, preview_field_limited,
};
