//! librdkafka 错误 → `KmError` 分类映射（02 §8.7；message + hint 中文可读，raw 已脱敏）。

use km_core::error::{ErrorCode, KmError};
use km_core::redact::redact;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Connect,
    Admin,
    Fetch,
    Produce,
    Group,
}

fn error_code_of(err: &KafkaError) -> Option<RDKafkaErrorCode> {
    match err {
        KafkaError::AdminOp(c)
        | KafkaError::ConsumerCommit(c)
        | KafkaError::ConsumerQueueClose(c)
        | KafkaError::Flush(c)
        | KafkaError::Global(c)
        | KafkaError::GroupListFetch(c)
        | KafkaError::MessageConsumption(c)
        | KafkaError::MessageConsumptionFatal(c)
        | KafkaError::MessageProduction(c)
        | KafkaError::MetadataFetch(c)
        | KafkaError::OffsetFetch(c)
        | KafkaError::Rebalance(c)
        | KafkaError::SetPartitionOffset(c)
        | KafkaError::StoreOffset(c)
        | KafkaError::MockCluster(c) => Some(*c),
        _ => None,
    }
}

pub fn map_kafka_error(err: &KafkaError, secrets: &[String], stage: Stage) -> KmError {
    let display = err.to_string();
    classify(&display, error_code_of(err), stage, secrets)
}

pub fn map_code_error(code: RDKafkaErrorCode, secrets: &[String], stage: Stage) -> KmError {
    classify(&format!("{code:?}"), Some(code), stage, secrets)
}

fn mk(code: ErrorCode, message: &str, hint: &str, retryable: bool, raw: &str) -> KmError {
    let mut e = KmError::new(code, message).hint(hint).raw(raw);
    if retryable {
        e = e.retryable();
    }
    e
}

fn classify(display: &str, code: Option<RDKafkaErrorCode>, stage: Stage, secrets: &[String]) -> KmError {
    let raw = redact(display, secrets);
    let text = display.to_lowercase();

    if let Some(c) = code {
        use RDKafkaErrorCode as K;
        match c {
            K::TopicAuthorizationFailed
            | K::GroupAuthorizationFailed
            | K::ClusterAuthorizationFailed
            | K::TransactionalIdAuthorizationFailed
            | K::DelegationTokenAuthorizationFailed => {
                return mk(
                    ErrorCode::AuthorizationFailed,
                    "无权限（authorization failed）",
                    "请联系管理员授权，或更换具有权限的凭据后重试（EX-06）",
                    false,
                    &raw,
                );
            }
            K::SaslAuthenticationFailed
            | K::Authentication
            | K::IllegalSASLState
            | K::UnsupportedSASLMechanism
            | K::UnacceptableCredential => {
                return mk(
                    ErrorCode::AuthFailed,
                    "认证失败：请检查用户名、密码与 SASL 机制",
                    "确认用户名 / 密码正确，且机制与服务端配置一致（EX-05）",
                    true,
                    &raw,
                );
            }
            K::SSL => {
                return mk(
                    ErrorCode::TlsError,
                    "TLS 证书校验失败或握手失败",
                    "请检查 CA 证书（PEM）、客户端证书 / 私钥与主机名校验设置（EX-04）",
                    false,
                    &raw,
                );
            }
            K::UnknownTopicOrPartition | K::UnknownTopic => {
                return mk(
                    ErrorCode::TopicNotFound,
                    "Topic 不存在或已被删除",
                    "请刷新 Topic 列表后重试（EX-08）",
                    true,
                    &raw,
                );
            }
            K::UnknownPartition => {
                return mk(
                    ErrorCode::InvalidInput,
                    "分区号无效",
                    "请选择该 Topic 的有效分区后重试",
                    false,
                    &raw,
                );
            }
            K::TopicAlreadyExists => {
                return mk(
                    ErrorCode::TopicAlreadyExists,
                    "Topic 已存在（TOPIC_ALREADY_EXISTS）",
                    "请更换名称后重试（EX-18）",
                    false,
                    &raw,
                );
            }
            K::InvalidTopic => {
                return mk(
                    ErrorCode::InvalidTopic,
                    "Topic 名称非法（INVALID_TOPIC_EXCEPTION）",
                    "仅允许 a-zA-Z0-9._-，长度 1–249",
                    false,
                    &raw,
                );
            }
            K::InvalidPartitions => {
                return mk(
                    ErrorCode::InvalidPartitionCount,
                    "分区数非法（INVALID_PARTITIONS）",
                    "分区数必须为 ≥1 的整数",
                    false,
                    &raw,
                );
            }
            K::InvalidReplicationFactor => {
                return mk(
                    ErrorCode::InvalidReplicationFactor,
                    "副本数超出可用 Broker 数（INVALID_REPLICATION_FACTOR）",
                    "请将副本数调整为 1–可用 Broker 数",
                    false,
                    &raw,
                );
            }
            K::MessageSizeTooLarge | K::MessageBatchTooLarge => {
                return mk(
                    ErrorCode::MessageTooLarge,
                    "消息超过 Broker 限制（MSG_SIZE_TOO_LARGE）",
                    "请减小消息内容或拆分后重试（EX-16）",
                    false,
                    &raw,
                );
            }
            K::OffsetOutOfRange => {
                return mk(
                    ErrorCode::OffsetOutOfRange,
                    "请求的 offset 越界（OFFSET_OUT_OF_RANGE）",
                    "请修正起始 offset 后重试（EX-09）",
                    false,
                    &raw,
                );
            }
            K::AllBrokersDown => {
                return mk(
                    ErrorCode::BrokerUnavailable,
                    "全部 Broker 不可用",
                    "请检查集群状态与网络连通性后重试（EX-07）",
                    true,
                    &raw,
                );
            }
            K::NotLeaderForPartition | K::LeaderNotAvailable | K::ReplicaNotAvailable => {
                return mk(
                    ErrorCode::BrokerUnavailable,
                    "分区 Leader 暂不可用（可能刚创建或正在切主）",
                    "请稍后重试；新建 Topic 后元数据就绪需要短暂等待（EX-18）",
                    true,
                    &raw,
                );
            }
            K::MessageTimedOut if stage == Stage::Produce => {
                return mk(
                    ErrorCode::SendTimeout,
                    "发送超时：Broker 未确认",
                    "可重试；确认 Broker 可用性与发送超时设置（BR-S05）",
                    true,
                    &raw,
                );
            }
            K::OperationTimedOut | K::TimedOutQueue | K::RequestTimedOut | K::MessageTimedOut => {
                return match stage {
                    Stage::Fetch => mk(
                        ErrorCode::FetchTimeout,
                        "拉取超时（15s）",
                        "已保留上一次成功加载的结果，可重试（EX-12）",
                        true,
                        &raw,
                    ),
                    Stage::Produce => mk(
                        ErrorCode::SendTimeout,
                        "发送超时：Broker 未确认",
                        "可重试；确认 Broker 可用性与发送超时设置（BR-S05）",
                        true,
                        &raw,
                    ),
                    _ => mk(
                        ErrorCode::ConnectionTimeout,
                        "请求超时：Broker 未在超时时间内响应",
                        "请检查网络、防火墙或地址端口（EX-03）",
                        true,
                        &raw,
                    ),
                };
            }
            K::BrokerTransportFailure | K::Resolve => {}
            K::CoordinatorNotAvailable
            | K::CoordinatorLoadInProgress
            | K::NotCoordinator
            | K::WaitingForCoordinator
            | K::RebalanceInProgress => {
                return mk(
                    ErrorCode::BrokerUnavailable,
                    "消费组协调器暂不可用，请稍后重试",
                    "消费组可能正在重平衡或协调器切换中，请稍后重试（EX-20）",
                    true,
                    &raw,
                );
            }
            K::GroupIdNotFound => {
                return mk(
                    ErrorCode::Unknown,
                    "消费组不存在或已被删除",
                    "请刷新消费组列表后重试",
                    false,
                    &raw,
                );
            }
            K::Fenced | K::AssignmentLost => {
                return mk(
                    ErrorCode::Unknown,
                    "消费组状态已失效（成员被踢出或重平衡）",
                    "请重试或重新连接集群",
                    true,
                    &raw,
                );
            }
            _ => {}
        }
    }

    if text.contains("resolve")
        || text.contains("name or service not known")
        || text.contains("nodename")
        || text.contains("unknown host")
    {
        return mk(
            ErrorCode::DnsFailure,
            "无法解析主机，请检查地址与网络 / DNS",
            "确认主机名拼写正确且可被 DNS 解析（EX-02）",
            true,
            &raw,
        );
    }
    if text.contains("connection refused") {
        return mk(
            ErrorCode::ConnectionRefused,
            "连接被拒绝（Connection refused）",
            "确认 Broker 进程已启动并监听该端口（EX-03）",
            true,
            &raw,
        );
    }
    if text.contains("timed out") || text.contains("timeout") {
        return match stage {
            Stage::Fetch => mk(
                ErrorCode::FetchTimeout,
                "拉取超时（15s）",
                "已保留上一次成功加载的结果，可重试（EX-12）",
                true,
                &raw,
            ),
            Stage::Produce => mk(
                ErrorCode::SendTimeout,
                "发送超时：Broker 未确认",
                "可重试；确认 Broker 可用性与发送超时设置（BR-S05）",
                true,
                &raw,
            ),
            _ => mk(
                ErrorCode::ConnectionTimeout,
                "连接超时，请检查网络、防火墙或地址端口",
                "确认地址端口可达后重试（EX-03）；可在设置中调整连接超时",
                true,
                &raw,
            ),
        };
    }
    if text.contains("authentication") || text.contains("sasl") {
        return mk(
            ErrorCode::AuthFailed,
            "认证失败：请检查用户名、密码与 SASL 机制",
            "确认用户名 / 密码正确，且机制与服务端配置一致（EX-05）",
            true,
            &raw,
        );
    }
    if text.contains("certificate") || text.contains("ssl") || text.contains("key password") {
        return mk(
            ErrorCode::TlsError,
            "TLS 证书校验失败或握手失败",
            "请检查 CA 证书（PEM）、客户端证书 / 私钥与主机名校验设置（EX-04）",
            false,
            &raw,
        );
    }
    if text.contains("broker transport failure")
        || text.contains("all brokers")
        || text.contains("broker is down")
    {
        return mk(
            ErrorCode::BrokerUnavailable,
            "无法连接 Broker（连接中断或全部 Broker 不可用）",
            "请检查集群状态与网络连通性后重试（EX-07）",
            true,
            &raw,
        );
    }
    let msg = format!("操作失败：{raw}");
    KmError::new(ErrorCode::Unknown, msg)
        .raw(raw)
        .hint("请重试；若持续失败请查看日志或联系管理员（EX-17）")
}
