//! 错误模型（02 §7.2）：`ErrorCode` + `KmError`，跨 IPC 序列化到前端。

use std::fmt;

use serde::{Deserialize, Serialize};
use specta::Type;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidInput,
    InvalidRegex,
    FormatError,
    DnsFailure,
    ConnectionTimeout,
    ConnectionRefused,
    TlsError,
    AuthFailed,
    AuthorizationFailed,
    BrokerUnavailable,
    TopicNotFound,
    TopicAlreadyExists,
    InvalidTopic,
    InvalidPartitionCount,
    InvalidReplicationFactor,
    MessageTooLarge,
    OffsetOutOfRange,
    SendTimeout,
    FileTooLarge,
    TooManyMessagesRequested,
    Cancelled,
    FetchTimeout,
    KeyringUnavailable,
    ConfigCorrupt,
    ConfigWriteFailed,
    FileIo,
    SchemaRegistryError,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct KmError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line_no: Option<u32>,
}

pub type KmResult<T> = Result<T, KmError>;

impl KmError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            hint: None,
            raw: None,
            retryable: false,
            field: None,
            line_no: None,
        }
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidInput, message)
    }

    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unknown, message)
    }

    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    pub fn raw(mut self, raw: impl Into<String>) -> Self {
        self.raw = Some(raw.into());
        self
    }

    pub fn retryable(mut self) -> Self {
        self.retryable = true;
        self
    }

    pub fn field(mut self, field: impl Into<String>) -> Self {
        self.field = Some(field.into());
        self
    }

    pub fn line_no(mut self, line_no: u32) -> Self {
        self.line_no = Some(line_no);
        self
    }
}

impl fmt::Display for KmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for KmError {}
