//! ClusterSession：连接配置 + 内存密钥 + 共享 Admin/Producer 客户端（02 §6.3 / §4.2）。

use std::fmt;
use std::sync::OnceLock;
use std::time::Duration;

use km_core::error::{KmError, KmResult};
use km_core::model::{ClusterInfo, ConnectionDetail};
use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::{Client, DefaultClientContext};
use rdkafka::config::FromClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::FutureProducer;

use crate::config_map::build_client_config;
use crate::error_map::{map_kafka_error, Stage};

/// 仅内存中的密钥；不序列化、不打印（Debug 只输出是否存在）。
#[derive(Clone, Default)]
pub struct ResolvedSecrets {
    pub sasl_password: Option<String>,
    pub ssl_key_password: Option<String>,
}

impl fmt::Debug for ResolvedSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ResolvedSecrets {{ sasl_password: {}, ssl_key_password: {} }}",
            self.sasl_password
                .as_deref()
                .map(|s| !s.is_empty())
                .unwrap_or(false),
            self.ssl_key_password
                .as_deref()
                .map(|s| !s.is_empty())
                .unwrap_or(false)
        )
    }
}

impl ResolvedSecrets {
    pub fn has_sasl_password(&self) -> bool {
        self.sasl_password
            .as_deref()
            .map(|s| !s.is_empty())
            .unwrap_or(false)
    }

    pub fn has_ssl_key_password(&self) -> bool {
        self.ssl_key_password
            .as_deref()
            .map(|s| !s.is_empty())
            .unwrap_or(false)
    }

    pub fn known_values(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(v) = &self.sasl_password {
            if !v.is_empty() {
                out.push(v.clone());
            }
        }
        if let Some(v) = &self.ssl_key_password {
            if !v.is_empty() {
                out.push(v.clone());
            }
        }
        out
    }

    pub fn redact_error(&self, err: &mut KmError) {
        km_core::redact::redact_error(err, &self.known_values());
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    pub connect_timeout_ms: u64,
    pub send_timeout_ms: u64,
}

pub struct ClusterSession {
    pub connection_id: String,
    pub config: ConnectionDetail,
    pub secrets: ResolvedSecrets,
    pub timeouts: Timeouts,
    pub admin: AdminClient<DefaultClientContext>,
    producer: OnceLock<FutureProducer>,
}

impl ClusterSession {
    pub fn new(
        config: ConnectionDetail,
        secrets: ResolvedSecrets,
        timeouts: Timeouts,
    ) -> KmResult<Self> {
        let client_cfg = build_client_config(&config, &secrets, timeouts.connect_timeout_ms);
        let admin = AdminClient::from_config(&client_cfg).map_err(|e| {
            let mut err = map_kafka_error(&e, &secrets.known_values(), Stage::Connect);
            err.message = format!("创建 Kafka 客户端失败：{}", err.message);
            err
        })?;
        Ok(Self {
            connection_id: config.id.clone(),
            config,
            secrets,
            timeouts,
            admin,
            producer: OnceLock::new(),
        })
    }

    pub fn client(&self) -> &Client<DefaultClientContext> {
        self.admin.inner()
    }

    pub fn admin_options(&self, timeout: Duration) -> AdminOptions {
        AdminOptions::new()
            .request_timeout(Some(timeout))
            .operation_timeout(Some(timeout))
    }

    pub fn known_secrets(&self) -> Vec<String> {
        self.secrets.known_values()
    }

    pub fn map_kafka_err(&self, err: &KafkaError, stage: Stage) -> KmError {
        map_kafka_error(err, &self.known_secrets(), stage)
    }

    pub fn map_code_err(&self, code: rdkafka::error::RDKafkaErrorCode, stage: Stage) -> KmError {
        crate::error_map::map_code_error(code, &self.known_secrets(), stage)
    }

    pub fn redact(&self, mut err: KmError) -> KmError {
        self.secrets.redact_error(&mut err);
        err
    }

    /// 首次发送时懒创建幂等生产者（acks=all + enable.idempotence=true + linger.ms=5）。
    pub fn producer(&self) -> KmResult<FutureProducer> {
        if let Some(p) = self.producer.get() {
            return Ok(p.clone());
        }
        let mut cfg = build_client_config(
            &self.config,
            &self.secrets,
            self.timeouts.connect_timeout_ms,
        );
        cfg.set("acks", "all")
            .set("enable.idempotence", "true")
            .set(
                "message.timeout.ms",
                self.timeouts.send_timeout_ms.to_string(),
            )
            .set("linger.ms", "5");
        let p = FutureProducer::from_config(&cfg)
            .map_err(|e| self.map_kafka_err(&e, Stage::Produce))?;
        let _ = self.producer.set(p.clone());
        Ok(self.producer.get().cloned().unwrap_or(p))
    }

    /// 首批元数据拉通作为连通性判据（02 §8.1 步骤 3）。
    pub fn probe(&self, timeout: Duration) -> KmResult<(u32, Option<String>)> {
        let md = self
            .client()
            .fetch_metadata(None, timeout)
            .map_err(|e| self.map_kafka_err(&e, Stage::Connect))?;
        let cluster_id = self.client().fetch_cluster_id(timeout);
        Ok((md.brokers().len() as u32, cluster_id))
    }

    pub fn cluster_info(&self, broker_count: u32, cluster_id: Option<String>) -> ClusterInfo {
        ClusterInfo {
            connection_id: self.connection_id.clone(),
            broker_count: broker_count as i64,
            cluster_id,
        }
    }
}
