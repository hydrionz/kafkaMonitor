//! JobRegistry（02 §4.3 / §9.2）：fetch job 结束即移除；批量发送 job 保留已解析行与失败集合直到 `job_close`。
//! 同一 `job_id` 重复提交返回 `invalid_input`（幂等保护）。

use std::collections::HashMap;
use std::sync::Mutex;

use km_core::error::KmError;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct BatchFailedLine {
    pub line_no: u32,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub error: KmError,
}

#[derive(Debug, Clone)]
pub struct BatchJobContext {
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub total: u32,
    pub failed: Vec<BatchFailedLine>,
}

#[derive(Debug, Clone)]
pub struct BatchSnapshot {
    pub connection_id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub total: u32,
    pub failed: Vec<BatchFailedLine>,
}

pub enum JobEntry {
    Fetch {
        connection_id: String,
        cancel: CancellationToken,
    },
    Batch(Mutex<BatchJobContext>),
}

#[derive(Default)]
struct StagedJobFiles {
    /// fileId → 原始字节
    files: HashMap<String, Vec<u8>>,
    /// 字段（"key"/"value"）→ 当前 fileId（同字段重新选择时替换旧句柄，单对话框暂存 ≤ 32 MiB）
    by_field: HashMap<String, String>,
}

pub struct JobRegistry {
    inner: Mutex<HashMap<String, JobEntry>>,
    /// job_id → send_file_load 暂存文件表（纯内存，不落盘；job_close 释放）
    staged: Mutex<HashMap<String, StagedJobFiles>>,
}

fn duplicate_job(job_id: &str) -> KmError {
    KmError::invalid_input(format!("同一 job_id（{job_id}）的任务已在进行中"))
        .field("job_id")
        .hint("请等待当前任务结束，或由前端生成新的 UUID v4 作为 job_id")
}

impl JobRegistry {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            staged: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, JobEntry>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 注册 fetch job（重复 job_id → invalid_input）。
    pub fn try_insert_fetch(
        &self,
        job_id: &str,
        connection_id: &str,
    ) -> Result<CancellationToken, KmError> {
        let mut map = self.lock();
        if map.contains_key(job_id) {
            return Err(duplicate_job(job_id));
        }
        let token = CancellationToken::new();
        map.insert(
            job_id.to_string(),
            JobEntry::Fetch {
                connection_id: connection_id.to_string(),
                cancel: token.clone(),
            },
        );
        Ok(token)
    }

    /// 注册批量发送 job（重复 job_id → invalid_input）。
    pub fn try_insert_batch(&self, job_id: &str, ctx: BatchJobContext) -> Result<(), KmError> {
        let mut map = self.lock();
        if map.contains_key(job_id) {
            return Err(duplicate_job(job_id));
        }
        map.insert(job_id.to_string(), JobEntry::Batch(Mutex::new(ctx)));
        Ok(())
    }

    /// 仅移除 fetch 类型的 job（结束/失败时调用；不会误删同名 batch job）。
    pub fn finish_fetch(&self, job_id: &str) {
        let mut map = self.lock();
        if matches!(map.get(job_id), Some(JobEntry::Fetch { .. })) {
            map.remove(job_id);
        }
    }

    /// 取消 fetch job；未知 job 或 batch job 为 no-op。
    pub fn cancel_fetch(&self, job_id: &str) -> bool {
        let map = self.lock();
        match map.get(job_id) {
            Some(JobEntry::Fetch { cancel, .. }) => {
                cancel.cancel();
                true
            }
            _ => false,
        }
    }

    /// 断开连接/退出时取消该连接下全部 fetch job。
    pub fn cancel_for_connection(&self, connection_id: &str) {
        let map = self.lock();
        for entry in map.values() {
            if let JobEntry::Fetch {
                connection_id: cid,
                cancel,
            } = entry
            {
                if cid == connection_id {
                    cancel.cancel();
                }
            }
        }
    }

    pub fn cancel_all(&self) {
        let map = self.lock();
        for entry in map.values() {
            if let JobEntry::Fetch { cancel, .. } = entry {
                cancel.cancel();
            }
        }
    }

    pub fn batch_snapshot(&self, job_id: &str) -> Result<BatchSnapshot, KmError> {
        let map = self.lock();
        match map.get(job_id) {
            Some(JobEntry::Batch(ctx)) => {
                let ctx = ctx.lock().unwrap_or_else(|e| e.into_inner());
                Ok(BatchSnapshot {
                    connection_id: ctx.connection_id.clone(),
                    topic: ctx.topic.clone(),
                    partition: ctx.partition,
                    total: ctx.total,
                    failed: ctx.failed.clone(),
                })
            }
            _ => Err(KmError::invalid_input("批量任务不存在或已关闭，请重新发送")
                .field("job_id")
                .hint("请重新发起批量发送")),
        }
    }

    pub fn update_batch_failed(&self, job_id: &str, failed: Vec<BatchFailedLine>) {
        let map = self.lock();
        if let Some(JobEntry::Batch(ctx)) = map.get(job_id) {
            let mut ctx = ctx.lock().unwrap_or_else(|e| e.into_inner());
            ctx.failed = failed;
        }
    }

    /// 暂存 send_file_load 读到的字节（按 job_id 名下、按 fileId 索引）；同字段再次加载替换旧句柄。
    /// 返回后端生成的 fileId（UUID v4）。
    pub fn stage_file(&self, job_id: &str, field: &str, bytes: Vec<u8>) -> String {
        let file_id = uuid::Uuid::new_v4().to_string();
        let mut staged = self.staged.lock().unwrap_or_else(|e| e.into_inner());
        let entry = staged.entry(job_id.to_string()).or_default();
        if let Some(old_id) = entry.by_field.insert(field.to_string(), file_id.clone()) {
            entry.files.remove(&old_id);
        }
        entry.files.insert(file_id.clone(), bytes);
        file_id
    }

    /// 取该 job_id 名下的暂存文件字节；未知/已释放/不属于该 job 返回 None。
    pub fn get_staged(&self, job_id: &str, file_id: &str) -> Option<Vec<u8>> {
        let staged = self.staged.lock().unwrap_or_else(|e| e.into_inner());
        staged
            .get(job_id)
            .and_then(|entry| entry.files.get(file_id))
            .cloned()
    }

    /// 幂等：释放批量 job 上下文 + 该 job_id 下全部暂存文件句柄（单条/批量均适用；无上下文返回成功）。
    pub fn close(&self, job_id: &str) {
        {
            let mut map = self.lock();
            if matches!(map.get(job_id), Some(JobEntry::Batch(_))) {
                map.remove(job_id);
            }
        }
        let mut staged = self.staged.lock().unwrap_or_else(|e| e.into_inner());
        staged.remove(job_id);
    }
}

impl Default for JobRegistry {
    fn default() -> Self {
        Self::new()
    }
}
