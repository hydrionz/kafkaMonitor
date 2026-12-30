//! km-kafka：librdkafka（rdkafka 0.40 / librdkafka 2.16.0）封装：
//! 会话与配置映射、Admin 查询/创建、消息拉取（assign-only）、发送（幂等）、消费组与水位查询、错误分类。

pub mod admin;
pub mod config_map;
pub mod error_map;
pub mod fetch;
pub mod groups;
pub mod produce;
pub mod session;
pub mod watermarks;
