//! W0 keyring 可用性 spike：在当前操作系统凭据库上对一条探针凭据做 set/get/update/delete。
//!
//! 运行：cargo run -p km-store --example keyring_spike
//! 退出码：0 = OS 凭据库可用；2 = 不可用/失败（应用按 BR-C08 降级为会话内保存、不落盘）。

use keyring::Entry;

const SERVICE: &str = "KafkaMonitor.W0Spike";
const ACCOUNT: &str = "probe";

fn main() {
    match run() {
        Ok(()) => println!("[PASS] keyring 可用：set/get/update/delete 全部成功（service={SERVICE}, account={ACCOUNT}）"),
        Err(e) => {
            println!("[UNAVAILABLE] keyring 不可用或失败：{e}（降级路径：仅会话内保存，不落盘）");
            std::process::exit(2);
        }
    }
}

fn run() -> Result<(), String> {
    let entry = Entry::new(SERVICE, ACCOUNT).map_err(|e| format!("Entry::new: {e}"))?;

    // 清理可能残留的探针凭据（重复运行）
    let _ = entry.delete_credential();

    entry
        .set_password("w0-secret-v1")
        .map_err(|e| format!("set_password(v1): {e}"))?;
    let v1 = entry
        .get_password()
        .map_err(|e| format!("get_password(v1): {e}"))?;
    if v1 != "w0-secret-v1" {
        return Err(format!("get_password(v1) 返回值不匹配: {v1:?}"));
    }

    entry
        .set_password("w0-secret-v2")
        .map_err(|e| format!("set_password(v2/update): {e}"))?;
    let v2 = entry
        .get_password()
        .map_err(|e| format!("get_password(v2): {e}"))?;
    if v2 != "w0-secret-v2" {
        return Err(format!("get_password(v2) 返回值不匹配: {v2:?}"));
    }

    entry
        .delete_credential()
        .map_err(|e| format!("delete_credential: {e}"))?;
    match entry.get_password() {
        Err(keyring::Error::NoEntry) => Ok(()),
        Err(e) => Err(format!("delete 后 get_password 非 NoEntry 错误: {e}")),
        Ok(v) => Err(format!("delete 后仍能读到凭据: {v:?}")),
    }
}
