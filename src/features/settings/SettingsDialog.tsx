// P-08 全局设置对话框：读取 / 显示 / 连接 / 日志 / 关于；保存即写入 settings.json 并即时生效
import { useState } from "react";
import { appStore, useAppState } from "../../app/store";
import { Icon } from "../../app/icons";
import { Modal } from "../../app/ui";
import { toKmError } from "../../ipc/contract";
import type { Settings } from "../../ipc/contract";

const TS_FORMATS: [string, string][] = [
  ["yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd HH:mm:ss.SSS（本地时间，默认）"],
  ["iso", "ISO 8601（2026-12-30T06:00:05.120Z）"],
  ["HH:mm:ss.SSS", "HH:mm:ss.SSS（仅时间）"],
];

export function SettingsDialog() {
  const st = useAppState();
  const cur = st.settings as Settings;
  const info = st.info;
  const [fetchN, setFetchN] = useState(String(cur.defaultFetchCount));
  const [limitMiB, setLimitMiB] = useState(String(Math.round(cur.detailRenderLimitBytes / 1048576)));
  const [tsFormat, setTsFormat] = useState(cur.timestampFormat);
  const [showInternal, setShowInternal] = useState(cur.showInternalTopics);
  const [cTimeoutSec, setCTimeoutSec] = useState(String(Math.round(cur.connectTimeoutMs / 1000)));
  const [sTimeoutSec, setSTimeoutSec] = useState(String(Math.round(cur.sendTimeoutMs / 1000)));
  const [logLevel, setLogLevel] = useState<"info" | "debug">(cur.logLevel);
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [saving, setSaving] = useState(false);

  const close = () => {
    if (!saving) appStore.closeDialog();
  };

  const fillDefaults = () => {
    setFetchN("100");
    setLimitMiB("1");
    setTsFormat("yyyy-MM-dd HH:mm:ss.SSS");
    setShowInternal(false);
    setCTimeoutSec("10");
    setSTimeoutSec("30");
    setLogLevel("info");
    setErrors({});
  };

  const save = async () => {
    if (saving) return;
    const next: Record<string, string> = {};
    const fetchVal = Number(fetchN);
    const limitVal = Number(limitMiB);
    const cSec = Number(cTimeoutSec);
    const sSec = Number(sTimeoutSec);
    if (!Number.isInteger(fetchVal) || fetchVal < 1 || fetchVal > 1000) next.defaultFetchCount = "默认拉取条数必须为 1–1000 的整数";
    if (!Number.isInteger(limitVal) || limitVal < 1 || limitVal > 16) next.detailRenderLimitBytes = "单条详情显示上限须为 1–16 MiB 的整数";
    if (!Number.isInteger(cSec) || cSec < 1 || cSec > 60) next.connectTimeoutMs = "连接超时须为 1–60 秒";
    if (!Number.isInteger(sSec) || sSec < 1 || sSec > 120) next.sendTimeoutMs = "发送超时须为 1–120 秒";
    setErrors(next);
    if (Object.keys(next).length) return;
    setSaving(true);
    try {
      await appStore.updateSettings({
        defaultFetchCount: fetchVal,
        detailRenderLimitBytes: limitVal * 1048576,
        timestampFormat: tsFormat,
        showInternalTopics: showInternal,
        connectTimeoutMs: cSec * 1000,
        sendTimeoutMs: sSec * 1000,
        logLevel,
      });
      appStore.closeDialog();
      appStore.toast("设置已保存并即时生效（settings.json）", "success");
    } catch (e) {
      const err = toKmError(e);
      if (err.field) setErrors({ [err.field]: err.message });
      appStore.toast("保存设置失败：" + err.message, "error");
      setSaving(false);
    }
  };

  return (
    <Modal
      title="全局设置"
      width={640}
      onClose={close}
      footer={
        <>
          <button type="button" className="btn ghost" onClick={fillDefaults}>
            恢复默认
          </button>
          <span className="foot-spacer" />
          <button type="button" className="btn" onClick={close}>
            取消
          </button>
          <button type="button" className="btn primary" disabled={saving} onClick={() => void save()}>
            <Icon name={saving ? "refresh" : "save"} className={saving ? "spin" : undefined} /> {saving ? "保存中…" : "保存"}
          </button>
        </>
      }
    >
      <div className="form settings-form">
        <div className="settings-group">
          <div className="section-title">读取</div>
          <div className="form-grid">
            <label className="field">
              <span className="field-label">默认拉取条数</span>
              <input className="input" type="number" min={1} max={1000} value={fetchN} onChange={(e) => setFetchN(e.target.value)} />
              <span className="hint">每分区最多 N 条，范围 1–1000（BR-M01）</span>
              {errors.defaultFetchCount && <span className="err">{errors.defaultFetchCount}</span>}
            </label>
            <label className="field">
              <span className="field-label">单条详情显示上限（MiB）</span>
              <input className="input" type="number" min={1} max={16} step={1} value={limitMiB} onChange={(e) => setLimitMiB(e.target.value)} />
              <span className="hint">范围 1–16 MiB；超过则截断显示并提示，保存原始字节不受限（BR-M09）</span>
              {errors.detailRenderLimitBytes && <span className="err">{errors.detailRenderLimitBytes}</span>}
            </label>
          </div>
        </div>
        <div className="settings-group">
          <div className="section-title">显示</div>
          <div className="form-grid">
            <label className="field">
              <span className="field-label">时间戳格式</span>
              <select className="select" value={tsFormat} onChange={(e) => setTsFormat(e.target.value)}>
                {TS_FORMATS.map(([v, lb]) => (
                  <option key={v} value={v}>
                    {lb}
                  </option>
                ))}
              </select>
              {errors.timestampFormat && <span className="err">{errors.timestampFormat}</span>}
            </label>
            <div className="field">
              <span className="field-label">浏览</span>
              <label className="chk">
                <input type="checkbox" checked={showInternal} onChange={(e) => setShowInternal(e.target.checked)} /> 显示内部 Topic（__consumer_offsets 等，BR-B02）
              </label>
              <span className="hint">与 Topics 列表页开关双向同步；内部 Topic 名称以 __ 开头</span>
            </div>
          </div>
        </div>
        <div className="settings-group">
          <div className="section-title">连接</div>
          <div className="form-grid">
            <label className="field">
              <span className="field-label">连接超时（秒）</span>
              <input className="input" type="number" min={1} max={60} value={cTimeoutSec} onChange={(e) => setCTimeoutSec(e.target.value)} />
              <span className="hint">Test 与正式连接共用（BR-C06），默认 10 s</span>
              {errors.connectTimeoutMs && <span className="err">{errors.connectTimeoutMs}</span>}
            </label>
            <label className="field">
              <span className="field-label">发送超时（秒）</span>
              <input className="input" type="number" min={1} max={120} value={sTimeoutSec} onChange={(e) => setSTimeoutSec(e.target.value)} />
              <span className="hint">默认 30 s（BR-S05）</span>
              {errors.sendTimeoutMs && <span className="err">{errors.sendTimeoutMs}</span>}
            </label>
          </div>
        </div>
        <div className="settings-group">
          <div className="section-title">日志</div>
          <div className="form-grid">
            <label className="field">
              <span className="field-label">日志级别</span>
              <select className="select" value={logLevel} onChange={(e) => setLogLevel(e.target.value as "info" | "debug")}>
                <option value="info">info（默认）</option>
                <option value="debug">debug</option>
              </select>
              <span className="hint">本地滚动日志；敏感字段脱敏，不记录消息内容（PLAT-05 / NFR-SEC-01）</span>
            </label>
            <label className="field">
              <span className="field-label">界面语言</span>
              <select className="select" disabled>
                <option>简体中文（默认）</option>
                <option>English（P2 预留）</option>
              </select>
              <span className="hint">PLAT-02：MVP 仅简体中文；英文为 P2</span>
            </label>
          </div>
        </div>
        <div className="settings-group">
          <div className="section-title">关于</div>
          <div className="about-grid">
            <div>
              <span className="k">版本</span>
              <span className="v mono">{info?.version ?? "-"}</span>
            </div>
            <div>
              <span className="k">数据目录</span>
              <span className="v mono small">{info?.configDir ?? "-"}</span>
            </div>
            <div>
              <span className="k">日志目录</span>
              <span className="v mono small">{info?.logDir ?? "-"}</span>
              <button
                type="button"
                className="link-btn"
                onClick={() => {
                  const dir = info?.logDir;
                  void navigator.clipboard
                    ?.writeText(dir ?? "")
                    .then(() => appStore.toast("已复制日志目录路径：" + (dir ?? "-")))
                    .catch(() => appStore.toast("日志目录：" + (dir ?? "-")));
                }}
              >
                复制日志目录
              </button>
            </div>
            <div>
              <span className="k">凭据存储</span>
              <span className="v">操作系统凭据库（不可用时降级为每次连接输入，不落明文，BR-C08）</span>
            </div>
          </div>
        </div>
      </div>
    </Modal>
  );
}
