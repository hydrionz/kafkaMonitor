//! km-core：纯逻辑层（DTO、错误模型、常量、规则纯函数），无 IO、无运行时。

pub mod constants;
pub mod error;
pub mod model;
pub mod redact;
pub mod rules;
pub mod time_util;
