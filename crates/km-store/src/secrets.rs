//! OS 凭据库（keyring 3；BR-C07/C08、02 §6.2）。
//! - service = `kafka-monitor`
//! - account = `conn:<connectionId>:sasl_password` / `conn:<connectionId>:ssl_key_password`
//! - 不可用（Linux 无 Secret Service / 拒绝访问）时返回 keyring_unavailable，调用方降级为“会话内输入、不落盘”

use keyring::Entry;
use km_core::constants::KEYRING_SERVICE;
use km_core::error::{ErrorCode, KmError, KmResult};

pub const SASL_PASSWORD: &str = "sasl_password";
pub const SSL_KEY_PASSWORD: &str = "ssl_key_password";

pub fn account(connection_id: &str, kind: &str) -> String {
    format!("conn:{connection_id}:{kind}")
}

fn keyring_err(action: &str, e: keyring::Error) -> KmError {
    match e {
        keyring::Error::PlatformFailure(inner) => KmError::new(
            ErrorCode::KeyringUnavailable,
            "操作系统凭据库不可用：密码仅本次会话有效，不会被保存",
        )
        .hint("请检查系统凭据服务（Windows 凭据管理器 / macOS Keychain / Linux Secret Service）；凭据库不可用时每次连接需重新输入（BR-C08 / EX-21）")
        .raw(format!("{action}: {inner}")),
        other => KmError::new(
            ErrorCode::KeyringUnavailable,
            format!("读写操作系统凭据库失败（{action}）"),
        )
        .hint("请重试；凭据库不可用时密码仅本次会话有效（BR-C08 / EX-21）")
        .raw(other.to_string()),
    }
}

/// 只读探测凭据库是否可用：无该探针条目（NoEntry）说明后端可用。
pub fn available() -> bool {
    match Entry::new(KEYRING_SERVICE, "__availability_probe__") {
        Ok(entry) => matches!(entry.get_password(), Err(keyring::Error::NoEntry)),
        Err(_) => false,
    }
}

/// 读取凭据：不存在 → Ok(None)；后端异常 → Err(keyring_unavailable)。
pub fn get(connection_id: &str, kind: &str) -> KmResult<Option<String>> {
    let account = account(connection_id, kind);
    let entry = Entry::new(KEYRING_SERVICE, &account).map_err(|e| keyring_err("Entry::new", e))?;
    match entry.get_password() {
        Ok(value) => Ok(Some(value)),
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(e) => Err(keyring_err("get_password", e)),
    }
}

/// 写入/更新凭据（value 为空由调用方拒绝，不覆盖已有值）。
pub fn set(connection_id: &str, kind: &str, value: &str) -> KmResult<()> {
    let account = account(connection_id, kind);
    let entry = Entry::new(KEYRING_SERVICE, &account).map_err(|e| keyring_err("Entry::new", e))?;
    entry
        .set_password(value)
        .map_err(|e| keyring_err("set_password", e))
}

/// 删除凭据（不存在视为成功）。
pub fn delete(connection_id: &str, kind: &str) -> KmResult<()> {
    let account = account(connection_id, kind);
    let entry = Entry::new(KEYRING_SERVICE, &account).map_err(|e| keyring_err("Entry::new", e))?;
    match entry.delete_credential() {
        Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
        Err(e) => Err(keyring_err("delete_credential", e)),
    }
}

/// 连接删除时清理该前缀全部条目（BR-C09）。
pub fn delete_all_for_connection(connection_id: &str) {
    let _ = delete(connection_id, SASL_PASSWORD);
    let _ = delete(connection_id, SSL_KEY_PASSWORD);
}
