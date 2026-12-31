//! 业务规则纯函数（02 §4.5 / §8）：不依赖 IO 与运行时。

pub mod batch_parse;
pub mod content_type;
pub mod export;
pub mod fetch_plan;
pub mod filter;
pub mod lag;
pub mod sort;
pub mod validate;
