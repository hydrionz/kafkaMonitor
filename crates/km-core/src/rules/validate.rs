//! 入参校验与规范化（BR-C01~C04、BR-T01/T02、BR-M01、BR-S03；02 §7.1 不变式）。

use crate::constants::{
    DETAIL_RENDER_LIMIT_MAX, MAX_CONNECT_TIMEOUT_MS, MAX_FETCH_COUNT, MAX_SEND_TIMEOUT_MS,
    MIN_CONNECT_TIMEOUT_MS, MIN_FETCH_COUNT, MIN_SEND_TIMEOUT_MS,
};
use crate::error::{ErrorCode, KmError, KmResult};
use crate::model::{
    BatchSendRequest, ConnectionDraft, CreateTopicRequest, FetchRequest, FetchStart,
    FileLoadTextRequest, SaslConfig, SecurityProtocol, Settings, SettingsPatch, TlsConfig,
};

pub fn is_uuid_v4(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (i, &c) in b.iter().enumerate() {
        match i {
            8 | 13 | 18 | 23 => {
                if c != b'-' {
                    return false;
                }
            }
            14 => {
                if c != b'4' {
                    return false;
                }
            }
            19 => {
                if !matches!(c, b'8' | b'9' | b'a' | b'b' | b'A' | b'B') {
                    return false;
                }
            }
            _ => {
                if !c.is_ascii_hexdigit() {
                    return false;
                }
            }
        }
    }
    true
}

/// `job_id` 必填且为 UUID v4（02 v1.2 裁决）。
pub fn validate_job_id(job_id: &str) -> KmResult<()> {
    if job_id.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 job_id（需为 UUID v4 字符串）")
            .field("job_id")
            .hint("由前端生成 UUID v4 作为 job_id 后重试"));
    }
    if !is_uuid_v4(job_id) {
        return Err(
            KmError::invalid_input(format!("job_id 非法：「{job_id}」不是合法的 UUID v4"))
                .field("job_id")
                .hint("请由前端生成 UUID v4（如 crypto.randomUUID()）作为 job_id"),
        );
    }
    Ok(())
}

/// Bootstrap Servers 校验：逗号分隔的 `host:port`（支持 `[IPv6]:port`），端口必填 1–65535。
pub fn validate_bootstrap_servers(raw: &str) -> Result<(), String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("请输入 Bootstrap Servers（host:port，多个用逗号分隔）".to_string());
    }
    let parts: Vec<&str> = s
        .split(',')
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .collect();
    if parts.is_empty() {
        return Err("请输入 Bootstrap Servers（host:port，多个用逗号分隔）".to_string());
    }
    for part in parts {
        match parse_host_port(part) {
            None => {
                return Err(format!(
                    "格式非法：「{part}」应为 host:port（如 localhost:9092；IPv6 写作 [::1]:9092）"
                ));
            }
            Some((_host, port)) if port == 0 || port > 65535 => {
                return Err(format!("端口超出范围（1–65535）：「{part}」"));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

fn parse_host_port(part: &str) -> Option<(String, u32)> {
    if let Some(rest) = part.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        if host.is_empty() || !host.chars().all(|c| c.is_ascii_hexdigit() || c == ':') {
            return None;
        }
        let after = &rest[end + 1..];
        let port_str = after.strip_prefix(':')?;
        if port_str.is_empty() || !port_str.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let port: u32 = port_str.parse().ok()?;
        return Some((host.to_string(), port));
    }
    let idx = part.rfind(':')?;
    let (host, port_part) = part.split_at(idx);
    let port_str = &port_part[1..];
    if host.is_empty() || port_str.is_empty() {
        return None;
    }
    if !port_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let bytes = host.as_bytes();
    let ok_host = bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'.' || *b == b'-')
        && bytes
            .first()
            .map(|b| b.is_ascii_alphanumeric())
            .unwrap_or(false)
        && bytes
            .last()
            .map(|b| b.is_ascii_alphanumeric())
            .unwrap_or(false);
    if !ok_host {
        return None;
    }
    let port: u32 = port_str.parse().ok()?;
    Some((host.to_string(), port))
}

/// 连接表单结构校验（BR-C01~C04）；has_sasl_password = 本次输入非空或凭据库已保存。
pub fn validate_connection_draft(draft: &ConnectionDraft, has_sasl_password: bool) -> KmResult<()> {
    if draft.name.trim().is_empty() {
        return Err(KmError::invalid_input("请输入连接名称")
            .field("name")
            .hint("请修正表单后重试"));
    }
    if let Err(msg) = validate_bootstrap_servers(&draft.bootstrap_servers) {
        return Err(KmError::invalid_input(msg)
            .field("bootstrapServers")
            .hint("请修正表单后重试"));
    }
    let is_sasl = matches!(
        draft.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    );
    let is_tls = matches!(
        draft.security_protocol,
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
    );
    if is_sasl {
        let sasl = draft.sasl.as_ref().ok_or_else(|| {
            KmError::invalid_input("请选择 SASL 机制")
                .field("saslMechanism")
                .hint("SASL_PLAINTEXT / SASL_SSL 需要选择机制（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）")
        })?;
        if sasl.username.trim().is_empty() {
            return Err(KmError::invalid_input("请输入 SASL 用户名")
                .field("saslUsername")
                .hint("请修正表单后重试"));
        }
        if !has_sasl_password {
            return Err(
                KmError::invalid_input("请输入 SASL 密码（将存入操作系统凭据库）")
                    .field("saslPassword")
                    .hint("凭据仅保存在操作系统凭据库，不落入配置文件"),
            );
        }
    }
    if is_tls {
        if let Some(tls) = &draft.tls {
            let has_cert = non_empty(&tls.client_cert_path);
            let has_key = non_empty(&tls.client_key_path);
            if has_cert != has_key {
                return Err(
                    KmError::invalid_input("双向认证（mTLS）需同时提供客户端证书与私钥")
                        .field("clientKeyPath")
                        .hint("客户端证书与私钥必须成对提供（PEM 格式）"),
                );
            }
        }
    }
    Ok(())
}

fn non_empty(v: &Option<String>) -> bool {
    v.as_deref().map(|s| !s.trim().is_empty()).unwrap_or(false)
}

/// 清理并规范化连接草稿（去空白、按协议裁剪无关段、kafkaVersion 固定 auto）。
pub fn normalize_draft(draft: &ConnectionDraft) -> ConnectionDraft {
    let mut out = draft.clone();
    out.name = draft.name.trim().to_string();
    out.bootstrap_servers = draft
        .bootstrap_servers
        .split(',')
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join(",");
    out.kafka_version = Some(crate::model::KafkaVersion::Auto);
    let is_sasl = matches!(
        draft.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    );
    let is_tls = matches!(
        draft.security_protocol,
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
    );
    out.sasl = if is_sasl {
        draft.sasl.as_ref().map(|s| SaslConfig {
            mechanism: s.mechanism,
            username: s.username.trim().to_string(),
        })
    } else {
        None
    };
    out.tls = if is_tls {
        Some(match &draft.tls {
            Some(t) => TlsConfig {
                ca_path: t
                    .ca_path
                    .as_ref()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                client_cert_path: t
                    .client_cert_path
                    .as_ref()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                client_key_path: t
                    .client_key_path
                    .as_ref()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                verify_hostname: t.verify_hostname,
            },
            None => TlsConfig::default(),
        })
    } else {
        None
    };
    out.advanced_props = draft
        .advanced_props
        .as_ref()
        .filter(|m| !m.is_empty())
        .cloned();
    out.note = draft
        .note
        .as_ref()
        .map(|n| n.trim().to_string())
        .filter(|n| !n.is_empty());
    out.schema_registry_id = draft.schema_registry_id.clone().filter(|s| !s.is_empty());
    out
}

/// Topic 名称校验（BR-T01）。
pub fn validate_topic_name(name: &str) -> KmResult<()> {
    if name.is_empty() {
        return Err(KmError::new(ErrorCode::InvalidTopic, "Topic 名称不能为空")
            .field("name")
            .hint("请输入符合 Kafka 规则的名称（仅 a-zA-Z0-9._-，长度 1–249）"));
    }
    let len = name.chars().count();
    if len > 249 {
        return Err(KmError::new(
            ErrorCode::InvalidTopic,
            format!("Topic 名称过长（{len} > 249）"),
        )
        .field("name")
        .hint("请缩短名称"));
    }
    if name == "." || name == ".." {
        return Err(
            KmError::new(ErrorCode::InvalidTopic, "Topic 名称不能为 . 或 ..")
                .field("name")
                .hint("请更换名称"),
        );
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
    {
        return Err(KmError::new(
            ErrorCode::InvalidTopic,
            "Topic 名称含非法字符：仅允许 a-zA-Z0-9._-",
        )
        .field("name")
        .hint("请移除非法字符后重试"));
    }
    Ok(())
}

/// 创建 Topic 校验（BR-T02；broker_count 可得时校验副本数上限）。
pub fn validate_create_topic(req: &CreateTopicRequest, broker_count: Option<u32>) -> KmResult<()> {
    validate_topic_name(&req.name)?;
    if req.partitions < 1 {
        return Err(
            KmError::new(ErrorCode::InvalidPartitionCount, "分区数必须为 ≥1 的整数")
                .field("partitions")
                .hint("请输入 1 或更大的整数"),
        );
    }
    if req.replication_factor < 1 {
        return Err(KmError::new(
            ErrorCode::InvalidReplicationFactor,
            "副本数必须为 ≥1 的整数",
        )
        .field("replicationFactor")
        .hint("请输入 1 或更大的整数"));
    }
    if let Some(brokers) = broker_count {
        if req.replication_factor as u32 > brokers {
            return Err(KmError::new(
                ErrorCode::InvalidReplicationFactor,
                format!(
                    "副本数 {} 超出范围：可用 Broker 数为 {brokers}",
                    req.replication_factor
                ),
            )
            .field("replicationFactor")
            .hint(format!("请将副本数调整为 1–{brokers}")));
        }
    }
    if req.configs.iter().any(|c| c.key.trim().is_empty()) {
        return Err(KmError::invalid_input("配置项 Key 不能为空")
            .field("configs")
            .hint("请填写配置项 key（如 retention.ms）或删除空行"));
    }
    Ok(())
}

/// 拉取请求校验（BR-M01/M02；job_id 必填 UUID v4）。
pub fn validate_fetch_request(req: &FetchRequest) -> KmResult<()> {
    validate_job_id(&req.job_id)?;
    if req.connection_id.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 connection_id").field("connection_id"));
    }
    if req.topic.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 topic").field("topic"));
    }
    if req.max_per_partition < MIN_FETCH_COUNT || req.max_per_partition > MAX_FETCH_COUNT {
        return Err(KmError::invalid_input(format!(
            "拉取条数必须为 {MIN_FETCH_COUNT}–{MAX_FETCH_COUNT} 的整数"
        ))
        .field("maxPerPartition"));
    }
    match &req.start {
        FetchStart::Oldest | FetchStart::Newest => Ok(()),
        FetchStart::FromOffset { offset } => {
            if req.partition.is_none() {
                return Err(KmError::invalid_input("From Offset 仅在分区级可用")
                    .field("partition")
                    .hint(
                        "请在具体分区节点下使用 From Offset，或改用 Oldest / Newest / 时间范围",
                    ));
            }
            parse_offset_str(offset)
                .map(|_| ())
                .ok_or_else(|| KmError::invalid_input("Offset 必须为非负整数").field("offset"))
        }
        FetchStart::FromTimestamp { timestamp_ms } | FetchStart::ToTimestamp { timestamp_ms } => {
            if *timestamp_ms < 0 {
                return Err(KmError::invalid_input("时间戳无效（不能为负数）").field("timestamp"));
            }
            Ok(())
        }
    }
}

pub fn parse_offset_str(s: &str) -> Option<i64> {
    if s.is_empty() || !s.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

/// 设置校验（02 §6.1 / mock 约定范围）。
pub fn validate_settings(s: &Settings) -> KmResult<()> {
    if s.default_fetch_count < MIN_FETCH_COUNT || s.default_fetch_count > MAX_FETCH_COUNT {
        return Err(KmError::invalid_input("默认拉取条数必须为 1–1000 的整数")
            .field("defaultFetchCount")
            .hint("请修正后重试"));
    }
    if s.detail_render_limit_bytes < 1024 * 1024
        || s.detail_render_limit_bytes > DETAIL_RENDER_LIMIT_MAX
    {
        return Err(KmError::invalid_input("单条详情显示上限须在 1–16 MiB 之间")
            .field("detailRenderLimitBytes")
            .hint("请修正后重试"));
    }
    if s.timestamp_format.trim().is_empty() || s.timestamp_format.chars().count() > 100 {
        return Err(KmError::invalid_input("时间戳格式无效")
            .field("timestampFormat")
            .hint("请选择预设格式"));
    }
    if s.connect_timeout_ms < MIN_CONNECT_TIMEOUT_MS
        || s.connect_timeout_ms > MAX_CONNECT_TIMEOUT_MS
    {
        return Err(KmError::invalid_input("连接超时须在 1–60 秒之间")
            .field("connectTimeoutMs")
            .hint("请修正后重试"));
    }
    if s.send_timeout_ms < MIN_SEND_TIMEOUT_MS || s.send_timeout_ms > MAX_SEND_TIMEOUT_MS {
        return Err(KmError::invalid_input("发送超时须在 1–120 秒之间")
            .field("sendTimeoutMs")
            .hint("请修正后重试"));
    }
    Ok(())
}

pub fn apply_settings_patch(current: &Settings, patch: &SettingsPatch) -> Settings {
    let mut next = current.clone();
    if let Some(v) = patch.default_fetch_count {
        next.default_fetch_count = v;
    }
    if let Some(v) = patch.detail_render_limit_bytes {
        next.detail_render_limit_bytes = v;
    }
    if let Some(v) = &patch.timestamp_format {
        next.timestamp_format = v.clone();
    }
    if let Some(v) = patch.connect_timeout_ms {
        next.connect_timeout_ms = v;
    }
    if let Some(v) = patch.send_timeout_ms {
        next.send_timeout_ms = v;
    }
    if let Some(v) = patch.show_internal_topics {
        next.show_internal_topics = v;
    }
    if let Some(v) = patch.language {
        next.language = v;
    }
    if let Some(v) = patch.theme {
        next.theme = v;
    }
    if let Some(v) = patch.log_level {
        next.log_level = v;
    }
    next
}

/// 批量发送请求的基础校验（行级解析在 `batch_parse`）。
pub fn validate_batch_request(req: &BatchSendRequest) -> KmResult<()> {
    validate_job_id(&req.job_id)?;
    if req.connection_id.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 connection_id").field("connection_id"));
    }
    if req.topic.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 topic").field("topic"));
    }
    if req.key_format == crate::model::BinaryFormat::File {
        return Err(KmError::invalid_input("批量模式不支持文件来源")
            .field("keyFormat")
            .hint("请使用 String 或 Hex 格式"));
    }
    if req.value_format == crate::model::BinaryFormat::File {
        return Err(KmError::invalid_input("批量模式不支持文件来源")
            .field("valueFormat")
            .hint("请使用 String 或 Hex 格式"));
    }
    Ok(())
}

/// 单条发送请求基础校验（内容解析在 km-codec::parse；topic/partition 在命令层校验）。
pub fn validate_single_send_request(req: &crate::model::SingleSendRequest) -> KmResult<()> {
    validate_job_id(&req.job_id)?;
    if req.connection_id.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 connection_id").field("connection_id"));
    }
    if req.topic.trim().is_empty() {
        return Err(KmError::invalid_input("缺少 topic").field("topic"));
    }
    Ok(())
}

/// v1.3 增补⑤（#35 file_load_text）：path 必须为绝对路径（相对/空 → invalid_input，field="path"）。
pub fn validate_file_load_text_request(req: &FileLoadTextRequest) -> KmResult<()> {
    let path = req.path.trim();
    if path.is_empty() || !std::path::Path::new(path).is_absolute() {
        return Err(KmError::invalid_input("文件路径必须为绝对路径")
            .field("path")
            .hint("请通过「选择文件」对话框或拖拽选择本地文件"));
    }
    Ok(())
}
