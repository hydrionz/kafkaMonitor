//! 连接表单 → librdkafka 配置映射（02 §8.1）。
//! 密码类仅来自内存中的 `ResolvedSecrets`（OS 凭据库 / 会话输入），不落盘、不打印。

use km_core::model::{ConnectionDetail, SaslMechanism, SecurityProtocol};
use rdkafka::config::ClientConfig;

use crate::session::ResolvedSecrets;

pub fn build_client_config(
    conn: &ConnectionDetail,
    secrets: &ResolvedSecrets,
    connect_timeout_ms: u64,
) -> ClientConfig {
    let mut cfg = ClientConfig::new();
    let timeout = connect_timeout_ms.to_string();
    cfg.set("bootstrap.servers", &conn.bootstrap_servers)
        .set("api.version.request", "true")
        .set("allow.auto.create.topics", "false")
        .set("socket.connection.setup.timeout.ms", &timeout)
        .set("socket.timeout.ms", &timeout)
        .set("request.timeout.ms", &timeout);

    let proto = match conn.security_protocol {
        SecurityProtocol::Plaintext => "plaintext",
        SecurityProtocol::Ssl => "ssl",
        SecurityProtocol::SaslPlaintext => "sasl_plaintext",
        SecurityProtocol::SaslSsl => "sasl_ssl",
    };
    cfg.set("security.protocol", proto);

    let is_sasl = matches!(
        conn.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    );
    if is_sasl {
        if let Some(sasl) = &conn.sasl {
            let mech = match sasl.mechanism {
                SaslMechanism::Plain => "PLAIN",
                SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
                SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
            };
            cfg.set("sasl.mechanism", mech);
            cfg.set("sasl.username", &sasl.username);
        }
        if let Some(pw) = &secrets.sasl_password {
            cfg.set("sasl.password", pw);
        }
    }

    let is_tls = matches!(
        conn.security_protocol,
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
    );
    if is_tls {
        if let Some(tls) = &conn.tls {
            if let Some(ca) = tls.ca_path.as_deref().filter(|s| !s.is_empty()) {
                cfg.set("ssl.ca.location", ca);
            }
            let cert = tls.client_cert_path.as_deref().filter(|s| !s.is_empty());
            let key = tls.client_key_path.as_deref().filter(|s| !s.is_empty());
            if let (Some(cert), Some(key)) = (cert, key) {
                cfg.set("ssl.certificate.location", cert)
                    .set("ssl.key.location", key);
                if let Some(pw) = &secrets.ssl_key_password {
                    cfg.set("ssl.key.password", pw);
                }
            }
            if !tls.verify_hostname {
                cfg.set("ssl.endpoint.identification.algorithm", "none");
            }
        }
    }
    cfg
}
