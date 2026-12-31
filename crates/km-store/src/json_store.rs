//! JSON 文件原子读写（02 §6.1）：
//! - 写：pretty JSON → 同目录 `<file>.tmp` → flush + sync_all → rename（失败短暂重试后报 config_write_failed）
//! - 读：不存在 → 默认值；解析/校验失败或未知高版本 → 原文件备份为 `<file>.corrupt-<UTC>` 并降级默认值 + 通知

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use km_core::error::{ErrorCode, KmError, KmResult};
use km_core::time_util::{format_compact_utc_ms, now_ms};
use serde::de::DeserializeOwned;
use serde::Serialize;

pub const CURRENT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreNotice {
    pub message: String,
    pub hint: Option<String>,
}

pub struct LoadOutcome<T> {
    pub value: T,
    pub notice: Option<StoreNotice>,
}

pub struct JsonStore {
    dir: PathBuf,
}

fn write_error(file: &str, e: &std::io::Error) -> KmError {
    KmError::new(
        ErrorCode::ConfigWriteFailed,
        format!("写入配置文件失败：{file}"),
    )
    .hint("请检查磁盘空间与配置目录写权限")
    .raw(e.to_string())
}

impl JsonStore {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn corrupt_fallback<T: Default>(
        &self,
        path: &Path,
        file: &str,
        reason: String,
    ) -> LoadOutcome<T> {
        let backup_name = format!("{file}.corrupt-{}", format_compact_utc_ms(now_ms()));
        let backup_path = self.dir.join(&backup_name);
        let backed_up = fs::rename(path, &backup_path).is_ok();
        let message = if backed_up {
            format!("配置文件 {file} 损坏或不可读，已备份为 {backup_name} 并降级为默认配置")
        } else {
            format!("配置文件 {file} 损坏或不可读，已降级为默认配置")
        };
        LoadOutcome {
            value: T::default(),
            notice: Some(StoreNotice {
                message,
                hint: Some(format!(
                    "原因：{reason}；可在配置目录中核对或从备份手工修复"
                )),
            }),
        }
    }

    /// 读取并校验 `schemaVersion`，剥离后反序列化为 `T`。
    pub fn load<T: DeserializeOwned + Default>(&self, file: &str) -> LoadOutcome<T> {
        let path = self.dir.join(file);
        let text = match fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return LoadOutcome {
                    value: T::default(),
                    notice: None,
                };
            }
            Err(e) => return self.corrupt_fallback(&path, file, format!("读取失败：{e}")),
        };
        let mut value: serde_json::Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => return self.corrupt_fallback(&path, file, format!("JSON 解析失败：{e}")),
        };
        let version = value.get("schemaVersion").and_then(|v| v.as_u64());
        if version != Some(CURRENT_SCHEMA_VERSION as u64) {
            let reason = match version {
                Some(v) if v > CURRENT_SCHEMA_VERSION as u64 => {
                    format!("schemaVersion {v} 高于当前支持的版本 {CURRENT_SCHEMA_VERSION}")
                }
                Some(v) => format!("schemaVersion {v} 不受支持"),
                None => "缺少 schemaVersion".to_string(),
            };
            return self.corrupt_fallback(&path, file, reason);
        }
        if let Some(obj) = value.as_object_mut() {
            obj.remove("schemaVersion");
        }
        match serde_json::from_value::<T>(value) {
            Ok(v) => LoadOutcome {
                value: v,
                notice: None,
            },
            Err(e) => self.corrupt_fallback(&path, file, format!("内容校验失败：{e}")),
        }
    }

    /// 原子写入：临时文件 + flush + sync_all + rename（Windows 句柄占用时短暂重试）。
    pub fn save<T: Serialize>(&self, file: &str, value: &T) -> KmResult<()> {
        fs::create_dir_all(&self.dir).map_err(|e| write_error(file, &e))?;
        let mut v = serde_json::to_value(value).map_err(|e| {
            KmError::new(
                ErrorCode::ConfigWriteFailed,
                format!("序列化配置失败：{file}"),
            )
            .hint("请检查配置内容后重试")
            .raw(e.to_string())
        })?;
        if let Some(obj) = v.as_object_mut() {
            obj.insert(
                "schemaVersion".to_string(),
                serde_json::json!(CURRENT_SCHEMA_VERSION),
            );
        }
        let text = serde_json::to_string_pretty(&v).map_err(|e| {
            KmError::new(
                ErrorCode::ConfigWriteFailed,
                format!("序列化配置失败：{file}"),
            )
            .hint("请检查配置内容后重试")
            .raw(e.to_string())
        })?;
        let tmp = self.dir.join(format!("{file}.tmp"));
        let target = self.dir.join(file);
        {
            let mut f = fs::File::create(&tmp).map_err(|e| write_error(file, &e))?;
            f.write_all(text.as_bytes())
                .map_err(|e| write_error(file, &e))?;
            f.flush().map_err(|e| write_error(file, &e))?;
            f.sync_all().map_err(|e| write_error(file, &e))?;
        }
        let mut last_err: Option<std::io::Error> = None;
        for attempt in 0..4 {
            match fs::rename(&tmp, &target) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_err = Some(e);
                    if attempt < 3 {
                        std::thread::sleep(Duration::from_millis(30));
                    }
                }
            }
        }
        let _ = fs::remove_file(&tmp);
        Err(write_error(
            file,
            &last_err.unwrap_or_else(|| std::io::Error::other("rename failed")),
        ))
    }
}
