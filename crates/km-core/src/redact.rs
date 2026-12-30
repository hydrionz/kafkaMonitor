//! 凭据与日志脱敏（02 §6.2）：把已知密钥字面量替换为 `***`。

use crate::error::KmError;

pub fn redact(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret.as_str(), "***");
        }
    }
    out
}

pub fn redact_error(error: &mut KmError, secrets: &[String]) {
    error.message = redact(&error.message, secrets);
    if let Some(raw) = &error.raw {
        error.raw = Some(redact(raw, secrets));
    }
    if let Some(hint) = &error.hint {
        error.hint = Some(redact(hint, secrets));
    }
}
