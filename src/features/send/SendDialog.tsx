// P-05 发送消息对话框：单条（Key/Value Null+String/Hex、Headers）/ 批量（模式、分隔符、格式、行号级校验）、
// 进度（job://progress，按请求 job_id 关联）、结果反馈与重试失败项。
import { useEffect, useRef, useState } from "react";
import type { ReactNode } from "react";
import { appStore, useAppState } from "../../app/store";
import { Icon } from "../../app/icons";
import { Modal } from "../../app/ui";
import { fmtBytes, fmtInt, parseHexInput, uuid } from "../../app/utils";
import { pickOpenFile } from "../../app/nativeDialogs";
import { useFileDrop } from "../../app/fileDrop";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/client";
import type { BatchSendRequest, BatchSendResult, BinaryInput, BinaryFormat, KmError, LoadedFile, SendResult } from "../../ipc/client";
import { validateBatchInput, validateSingleInput, type BatchValidation } from "./sendValidation";

type HeaderRow = { key: string; valueText: string; null: boolean; format: "string" | "hex" };
type SingleFormat = "string" | "hex" | "file";
type SingleState = {
  keyNull: boolean;
  keyFormat: SingleFormat;
  keyText: string;
  keyFile: LoadedFile | null;
  valueNull: boolean;
  valueFormat: SingleFormat;
  valueText: string;
  valueFile: LoadedFile | null;
  headers: HeaderRow[];
};

const PREVIEW_MAX_BYTES = 2048;

function fileNameOf(path: string): string {
  return path.split(/[\\/]/).pop() || path;
}

// 前端即时预览（自动模式口径对齐 km-core::rules::content_type：可打印 UTF-8 文本否则 Hex；仅作展示，字节以后端为准）
function autoPreview(bytes: Uint8Array): { text: string; modeLabel: string } {
  const truncated = bytes.length > PREVIEW_MAX_BYTES;
  const sub = truncated ? bytes.subarray(0, PREVIEW_MAX_BYTES) : bytes;
  let text: string | null = null;
  try {
    const dec = new TextDecoder("utf-8", { fatal: true }).decode(sub);
    if (!/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F-\u009F]/.test(dec)) text = dec;
  } catch {
    text = null;
  }
  if (text != null) return { text: text + (truncated ? " …" : ""), modeLabel: "Text" };
  const out: string[] = [];
  for (let i = 0; i < sub.length; i++) out.push(sub[i].toString(16).padStart(2, "0").toUpperCase());
  return { text: out.join(" ") + (truncated ? " …" : ""), modeLabel: "Hex" };
}

type PreviewInfo = { state: string; summary: string; formatLabel: string };

function previewOf(isNull: boolean, format: SingleFormat, text: string, file: LoadedFile | null): PreviewInfo {
  const formatLabel = format === "file" ? "文件" : format === "hex" ? "Hex" : "String";
  if (isNull) return { state: "null（Kafka null）", summary: "发送 null（墓碑 / 空键），非空字节串", formatLabel };
  if (format === "file") {
    if (!file) return { state: "未选择文件", summary: "尚未选择文件：点击「选择文件…」或把文件拖入该字段", formatLabel };
    const fp = file.preview;
    const modeLb = fp.mode === "text" ? "Text" : "Hex";
    return {
      state: fileNameOf(file.path) + " · " + fmtInt(file.sizeBytes) + " 字节（" + fmtBytes(file.sizeBytes) + "）",
      summary: fp.preview + (fp.truncated ? " …" : "") + "（自动模式：" + modeLb + "）",
      formatLabel,
    };
  }
  if (format === "hex") {
    const r = parseHexInput(text);
    if (!r.ok) return { state: "格式错误", summary: "—", formatLabel };
    if (r.bytes.length === 0) return { state: "空字节串（0 字节）", summary: "（空字节串，0 字节）", formatLabel };
    const p = autoPreview(r.bytes);
    return { state: fmtInt(r.bytes.length) + " 字节（" + fmtBytes(r.bytes.length) + "）", summary: p.text + "（自动模式：" + p.modeLabel + "）", formatLabel };
  }
  const bytes = new TextEncoder().encode(String(text ?? ""));
  if (bytes.length === 0) return { state: "空字节串（0 字节）", summary: "（空字节串，0 字节）", formatLabel };
  const p = autoPreview(bytes);
  return { state: fmtInt(bytes.length) + " 字节（" + fmtBytes(bytes.length) + "）", summary: p.text + "（自动模式：" + p.modeLabel + "）", formatLabel };
}
type BatchState = {
  mode: "key_value" | "key_only" | "value_only";
  delimiter: string;
  keyFormat: "string" | "hex";
  valueFormat: "string" | "hex";
  text: string;
};

function batchReqOf(b: BatchState): {
  mode: BatchState["mode"];
  delimiter: string;
  keyFormat: "string" | "hex";
  valueFormat: "string" | "hex";
  lines: string;
} {
  return { mode: b.mode, delimiter: b.delimiter, keyFormat: b.keyFormat, valueFormat: b.valueFormat, lines: b.text };
}
type ResultState =
  | { kind: "single"; res: SendResult }
  | { kind: "batch"; res: BatchSendResult; retried?: { beforeFailed: number } }
  | { kind: "batchError"; error: KmError }
  | null;

export function SendDialog({ connId, topic, partition }: { connId: string; topic: string; partition: number | null }) {
  const st = useAppState();
  const fixed = partition != null;
  const topicSummary = st.caches[connId]?.topics?.find((t) => t.name === topic) ?? null;
  const partCount = topicSummary?.partitionCount ?? 0;

  useEffect(() => {
    if (!topicSummary) void appStore.ensureTopics(connId).catch(() => undefined);
  }, [connId, topicSummary]);

  const [mode, setMode] = useState<"single" | "batch">("single");
  const [targetPart, setTargetPart] = useState<string>(fixed ? String(partition) : "");
  const [single, setSingle] = useState<SingleState>({
    keyNull: false,
    keyFormat: "string",
    keyText: "",
    keyFile: null,
    valueNull: false,
    valueFormat: "string",
    valueText: "",
    valueFile: null,
    headers: [],
  });
  const [batch, setBatch] = useState<BatchState>({ mode: "key_value", delimiter: ",", keyFormat: "string", valueFormat: "string", text: "" });
  const [batchVal, setBatchVal] = useState<BatchValidation | null>(null);
  const [sending, setSending] = useState(false);
  const sendingRef = useRef(false);
  const [result, setResult] = useState<ResultState>(null);
  const jobIdRef = useRef<string | null>(null);
  const [activeJobId, setActiveJobId] = useState<string | null>(null);
  // OPT-06：单条发送的 job_id 同时承载 send_file_load 暂存文件句柄，对话框关闭时 job_close 释放
  const singleJobIdRef = useRef<string | null>(null);
  const [fileBusy, setFileBusy] = useState<{ key: boolean; value: boolean }>({ key: false, value: false });
  const [fileErrors, setFileErrors] = useState<{ key: KmError | null; value: KmError | null }>({ key: null, value: null });
  // OPT-01 批量模式从文本文件导入（file_load_text，≤ 4 MiB，无 job_id / 无暂存）
  const [batchImporting, setBatchImporting] = useState(false);
  const [batchImportErr, setBatchImportErr] = useState<KmError | null>(null);
  const [batchImportInfo, setBatchImportInfo] = useState<{ name: string; sizeBytes: number } | null>(null);
  const [pendingImport, setPendingImport] = useState<string | null>(null);
  useFileDrop("send:keyFile", (p) => void loadFile("key", p));
  useFileDrop("send:valueFile", (p) => void loadFile("value", p));
  useFileDrop("send:batchText", (p) => requestBatchImport(p));

  useEffect(() => {
    const t = window.setTimeout(() => setBatchVal(validateBatchInput(batchReqOf(batch))), 150);
    return () => window.clearTimeout(t);
  }, [batch]);

  // 非正常关闭（卸载）时的兜底释放：job_close 幂等
  useEffect(
    () => () => {
      const a = jobIdRef.current;
      jobIdRef.current = null;
      if (a) void ipc.jobClose(a).catch(() => undefined);
      const b = singleJobIdRef.current;
      singleJobIdRef.current = null;
      if (b && b !== a) void ipc.jobClose(b).catch(() => undefined);
    },
    [],
  );

  function singleJobId(): string {
    if (!singleJobIdRef.current) singleJobIdRef.current = uuid();
    return singleJobIdRef.current;
  }

  function patchSingle(patch: Partial<SingleState>) {
    setSingle((prev) => ({ ...prev, ...patch }));
  }

  async function loadFile(field: "key" | "value", path: string): Promise<void> {
    const label = field === "key" ? "Key" : "Value";
    const jid = singleJobId();
    setFileBusy((p) => ({ ...p, [field]: true }));
    setFileErrors((p) => ({ ...p, [field]: null }));
    try {
      const lf = await ipc.sendFileLoad({ job_id: jid, field, path });
      if (field === "key") patchSingle({ keyFormat: "file", keyNull: false, keyFile: lf });
      else patchSingle({ valueFormat: "file", valueNull: false, valueFile: lf });
    } catch (e) {
      const err = toKmError(e);
      setFileErrors((p) => ({ ...p, [field]: err }));
      appStore.toast("加载 " + label + " 文件失败：" + err.message, "error");
    } finally {
      setFileBusy((p) => ({ ...p, [field]: false }));
    }
  }

  async function pickFile(field: "key" | "value"): Promise<void> {
    try {
      const p = await pickOpenFile({ title: "选择 " + (field === "key" ? "Key" : "Value") + " 文件", filters: [{ name: "所有文件", extensions: ["*"] }] });
      if (p) await loadFile(field, p); // 取消（null）：不改动字段
    } catch (e) {
      appStore.toast("打开文件对话框失败：" + toKmError(e).message, "error");
    }
  }

  // 批量导入：已有内容时先内联确认（不占用全局 dialog）；取消不读文件、不改动文本
  function requestBatchImport(path: string): void {
    if (batchImporting) return;
    if (batch.text.trim() !== "") {
      setPendingImport(path);
      return;
    }
    void runImportBatch(path);
  }

  async function runImportBatch(path: string): Promise<void> {
    setPendingImport(null);
    setBatchImporting(true);
    setBatchImportErr(null);
    try {
      const res = await ipc.fileLoadText({ path });
      setBatch((prev) => ({ ...prev, text: res.text }));
      setBatchImportInfo({ name: fileNameOf(res.path), sizeBytes: res.sizeBytes });
    } catch (e) {
      setBatchImportErr(toKmError(e));
    } finally {
      setBatchImporting(false);
    }
  }

  async function pickBatchFile(): Promise<void> {
    try {
      const p = await pickOpenFile({
        title: "选择批量发送文本文件",
        filters: [
          { name: "文本 / CSV (*.txt, *.csv)", extensions: ["txt", "csv"] },
          { name: "所有文件", extensions: ["*"] },
        ],
      });
      if (p) requestBatchImport(p); // 取消（null）：不改动批量文本框
    } catch (e) {
      appStore.toast("打开文件对话框失败：" + toKmError(e).message, "error");
    }
  }

  const targetPartition = (): number | null => {
    if (fixed) return partition;
    return targetPart === "" ? null : Number(targetPart);
  };
  const toBin = (isNull: boolean, format: SingleFormat, text: string, file: LoadedFile | null = null): BinaryInput => {
    if (format === "file") return { isNull, format: "file" as BinaryFormat, text: "", fileId: isNull || !file ? null : file.fileId };
    return { isNull, format, text };
  };
  const singleReq = () => ({
    key: toBin(single.keyNull, single.keyFormat, single.keyText, single.keyFile),
    value: toBin(single.valueNull, single.valueFormat, single.valueText, single.valueFile),
    headers: single.headers.map((h) => ({ key: h.key, value: toBin(h.null, h.format, h.valueText) })),
  });
  const singleVal = validateSingleInput(singleReq());
  const keyErr = singleVal.errors.find((e) => e.field === "key")?.message ?? "";
  const valueErr = singleVal.errors.find((e) => e.field === "value")?.message ?? "";
  const headerErr = singleVal.errors.find((e) => e.field.startsWith("header"))?.message ?? "";

  const keyPrev = previewOf(single.keyNull, single.keyFormat, single.keyText, single.keyFile);
  const valPrev = previewOf(single.valueNull, single.valueFormat, single.valueText, single.valueFile);
  const targetLabel = fixed ? "分区 " + partition + "（固定）" : targetPart === "" ? "自动（分区器）" : "分区 " + targetPart;
  const canSend = mode === "single" ? singleVal.ok : !!(batchVal && batchVal.ok);
  const prog = sending && activeJobId ? st.jobProgress[activeJobId] ?? null : null;

  const close = () => {
    if (sendingRef.current) {
      appStore.toast("发送进行中，请稍候再关闭", "warn");
      return;
    }
    const jid = jobIdRef.current;
    jobIdRef.current = null;
    if (jid) void ipc.jobClose(jid).catch(() => undefined);
    // 单条发送 job 也调用 job_close（幂等）：释放 send_file_load 暂存的文件句柄
    const sjid = singleJobIdRef.current;
    singleJobIdRef.current = null;
    if (sjid && sjid !== jid) void ipc.jobClose(sjid).catch(() => undefined);
    appStore.closeDialog();
  };

  const sendSingle = async () => {
    if (sendingRef.current) return;
    if (!singleVal.ok) return;
    sendingRef.current = true;
    setSending(true);
    setResult(null);
    const req = singleReq();
    try {
      const res = await ipc.messageSend({
        job_id: singleJobId(),
        connection_id: connId,
        topic,
        partition: targetPartition(),
        key: req.key,
        value: req.value,
        headers: req.headers,
      });
      setResult({ kind: "single", res });
      if (res.ok) appStore.markTopicStale(connId, topic);
    } catch (e) {
      setResult({ kind: "single", res: { ok: false, error: toKmError(e) } });
    }
    sendingRef.current = false;
    setSending(false);
  };

  const sendBatch = async () => {
    if (sendingRef.current) return;
    const v = validateBatchInput(batchReqOf(batch));
    setBatchVal(v);
    if (!v.ok) return;
    const jobId = uuid();
    const req: BatchSendRequest = {
      job_id: jobId,
      connection_id: connId,
      topic,
      partition: targetPartition(),
      mode: batch.mode,
      delimiter: batch.delimiter,
      keyFormat: batch.keyFormat,
      valueFormat: batch.valueFormat,
      lines: batch.text,
    };
    sendingRef.current = true;
    setSending(true);
    setResult(null);
    jobIdRef.current = jobId;
    setActiveJobId(jobId);
    try {
      const res = await ipc.messageSendBatch(req);
      if (res.jobId) jobIdRef.current = res.jobId;
      setResult({ kind: "batch", res });
      if (res.succeeded > 0) appStore.markTopicStale(connId, topic);
    } catch (e) {
      setResult({ kind: "batchError", error: toKmError(e) });
    }
    sendingRef.current = false;
    setSending(false);
  };

  const retryBatch = async () => {
    if (sendingRef.current || !jobIdRef.current || !result || result.kind !== "batch") return;
    const beforeFailed = result.res.failed.length;
    sendingRef.current = true;
    setSending(true);
    try {
      const res = await ipc.batchRetry(jobIdRef.current);
      const newly = beforeFailed - res.failed.length;
      if (newly > 0) appStore.markTopicStale(connId, topic);
      setResult({ kind: "batch", res, retried: { beforeFailed } });
    } catch (e) {
      appStore.toast("重试失败：" + toKmError(e).message, "error");
    }
    sendingRef.current = false;
    setSending(false);
  };

  let resultNode: ReactNode = null;
  if (sending) {
    if (mode === "batch") {
      const total = prog?.total ?? batchVal?.total ?? 0;
      const done = prog?.done ?? 0;
      const pct = total ? Math.round((done / total) * 100) : 0;
      resultNode = (
        <div className="send-progress">
          <div className="progress">
            <div className="progress-fill" style={{ width: pct + "%" }} />
          </div>
          <span>
            发送中 {done} / {total}（job://progress）
          </span>
        </div>
      );
    } else {
      resultNode = (
        <div className="send-progress">
          <Icon name="refresh" className="spin" /> 发送中…（message_send）
        </div>
      );
    }
  } else if (result) {
    if (result.kind === "single") {
      const res = result.res;
      if (res.ok) {
        resultNode = (
          <div className="result-box ok">
            <div>
              <Icon name="check" /> <b>发送成功</b> · 分区 <b>{res.partition}</b> · Offset <span className="mono">{res.offset}</span> ·{" "}
              {res.timestampMs != null ? new Date(res.timestampMs).toLocaleString("zh-CN", { hour12: false }) : "-"}
              <div className="result-sub">发送完成后消息列表不会自动刷新；可回到 Data 页点击「拉取」核对。</div>
            </div>
          </div>
        );
      } else {
        const e = res.error ?? { code: "unknown", message: "发送失败", retryable: false };
        resultNode = (
          <div className="result-box fail">
            <div>
              <b>
                <Icon name="warning" /> 发送失败
              </b>{" "}
              <span className="code-badge">{e.code}</span>
              <div className="result-msg">{e.message}</div>
              {e.hint && <div className="result-sub">建议：{e.hint}</div>}
              {e.raw && <div className="result-sub mono">原始错误：{e.raw}</div>}
            </div>
            {e.retryable && (
              <button type="button" className="btn sm" onClick={() => void sendSingle()}>
                <Icon name="refresh" /> 重试
              </button>
            )}
          </div>
        );
      }
    } else if (result.kind === "batchError") {
      const e = result.error;
      resultNode = (
        <div className="result-box fail">
          <div>
            <b>
              <Icon name="warning" /> 批量发送失败
            </b>{" "}
            <span className="code-badge">{e.code}</span>
            <div className="result-msg">{e.message}</div>
            {e.hint && <div className="result-sub">建议：{e.hint}</div>}
            {e.line_no != null && <div className="result-sub">行号：第 {e.line_no} 行</div>}
          </div>
        </div>
      );
    } else {
      const res = result.res;
      const retryable = res.failed.some((f) => f.error?.retryable);
      const settled = res.failed.length === 0;
      resultNode = (
        <div className={"result-box " + (settled ? "ok" : "fail")} style={{ flexDirection: "column", alignItems: "stretch" }}>
          {result.retried ? (
            <div className="result-title">
              <Icon name="refresh" /> 重试完成：新增成功 <b>{result.retried.beforeFailed - res.failed.length}</b> 条 · 仍失败{" "}
              <b>{res.failed.length}</b> 条（共 {res.total} 条）
            </div>
          ) : (
            <div className="result-title">
              发送结果：成功 <b className="ok-text">{res.succeeded}</b> / 失败 <b className="fail-text">{res.failed.length}</b>（共 {res.total} 条）
            </div>
          )}
          {res.failed.length > 0 && (
            <>
              <div className="result-sub">失败项：行号 / 错误码 / 原因 · 可点击「重试失败项」仅重发失败行</div>
              <table className="table fail-table">
                <thead>
                  <tr>
                    <th style={{ width: 100 }}>行号</th>
                    <th style={{ width: 170 }}>错误码</th>
                    <th>原因</th>
                  </tr>
                </thead>
                <tbody>
                  {res.failed.map((f) => (
                    <tr key={f.lineNo}>
                      <td className="mono">第 {f.lineNo} 行</td>
                      <td className="mono">{f.error.code}</td>
                      <td>
                        {f.error.message}
                        {f.error.hint && <div className="muted small">{f.error.hint}</div>}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </>
          )}
          {settled && <div className="result-sub">全部发送成功；发送完成后消息列表不会自动刷新。</div>}
          {!settled && !retryable && result.retried && (
            <div className="result-sub">剩余失败项为不可重试错误（如 message_too_large），请修正内容后重新发送。</div>
          )}
          <div className="result-actions">
            {retryable && (
              <button type="button" className="btn sm" disabled={sending} onClick={() => void retryBatch()}>
                <Icon name="refresh" /> 重试失败项（仅重发失败行）
              </button>
            )}
          </div>
        </div>
      );
    }
  }

  const headerRows = single.headers;

  return (
    <Modal
      title={"发送消息 → " + topic + (fixed ? " / 分区 " + partition : "")}
      width={780}
      onClose={close}
      footer={
        <>
          <button type="button" className="btn" onClick={close}>
            关闭
          </button>
          <button
            type="button"
            className="btn primary"
            disabled={sending || !canSend}
            onClick={() => void (mode === "single" ? sendSingle() : sendBatch())}
          >
            <Icon name={sending ? "refresh" : "send"} className={sending ? "spin" : undefined} /> {sending ? "发送中…" : "发送"}
          </button>
        </>
      }
    >
      <div
        className="send-dialog"
        onKeyDown={(e) => {
          if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
            e.preventDefault();
            if (sending || !canSend) return;
            void (mode === "single" ? sendSingle() : sendBatch());
          }
        }}
      >
        <div className="send-top">
          <span className="seg-radio">
            <label className="chk">
              <input type="radio" name="send-mode" checked={mode === "single"} onChange={() => setMode("single")} /> 单条
            </label>
            <label className="chk">
              <input type="radio" name="send-mode" checked={mode === "batch"} onChange={() => setMode("batch")} /> 批量
            </label>
          </span>
          <span className="send-target">
            目标 Topic：<b className="mono">{topic}</b>
          </span>
          <label className="field-inline">
            分区{" "}
            <select className="select" disabled={fixed} value={fixed ? String(partition) : targetPart} onChange={(e) => setTargetPart(e.target.value)}>
              {fixed ? (
                <option value={String(partition)}>分区 {partition}（固定，来自分区节点）</option>
              ) : (
                <>
                  <option value="">自动（分区器：有 Key 按 Key 哈希，无 Key 默认策略）</option>
                  {partCount === 0 && <option value="">正在读取分区数…</option>}
                  {Array.from({ length: partCount }, (_, p) => (
                    <option key={p} value={String(p)}>
                      分区 {p}
                    </option>
                  ))}
                </>
              )}
            </select>
          </label>
        </div>
        <div className="hint send-target-hint">
          {fixed
            ? "从分区节点发起：固定发往该分区，忽略 Key 哈希。"
            : "从 Topic / Data 页发起：默认按分区器路由；可显式选择分区（显式分区优先）。"}
        </div>

        {mode === "single" ? (
          <div className="send-panel">
            <div className="send-field" data-file-drop="send:keyFile">
              <div className="send-field-head">
                <span className="sf-label">Key</span>
                <label className="chk">
                  <input type="checkbox" checked={single.keyNull} onChange={(e) => patchSingle({ keyNull: e.target.checked })} /> Null
                </label>
                <span className="seg" role="group" aria-label="Key 输入格式">
                  <button
                    type="button"
                    className={"seg-btn" + (single.keyFormat === "string" ? " active" : "")}
                    onClick={() => patchSingle({ keyFormat: "string" })}
                  >
                    String
                  </button>
                  <button
                    type="button"
                    className={"seg-btn" + (single.keyFormat === "hex" ? " active" : "")}
                    onClick={() => patchSingle({ keyFormat: "hex" })}
                  >
                    Hex
                  </button>
                  <button
                    type="button"
                    className={"seg-btn" + (single.keyFormat === "file" ? " active" : "")}
                    title="从本地文件加载 Key 字节（≤ 16 MiB，也可把文件拖入本字段）"
                    onClick={() => patchSingle({ keyFormat: "file" })}
                  >
                    文件
                  </button>
                </span>
                <span className="sf-bytes">{keyPrev.state}</span>
              </div>
              {single.keyFormat === "file" ? (
                <div className={"send-file-box" + (single.keyNull ? " disabled" : "")}>
                  <Icon name="file" />
                  {single.keyFile ? (
                    <>
                      <span className="sf-file-name mono" title={single.keyFile.path}>
                        {fileNameOf(single.keyFile.path)}
                      </span>
                      <span className="muted">
                        {fmtBytes(single.keyFile.sizeBytes)}（{fmtInt(single.keyFile.sizeBytes)} 字节）
                      </span>
                    </>
                  ) : (
                    <span className="muted">{fileBusy.key ? "正在读取文件…" : "尚未选择文件（可点击选择或把文件拖到此字段）"}</span>
                  )}
                  <span className="dv-spacer" />
                  <button type="button" className="btn sm" disabled={single.keyNull || fileBusy.key} onClick={() => void pickFile("key")}>
                    {single.keyFile ? "重新选择…" : "选择文件…"}
                  </button>
                  {single.keyFile && (
                    <button
                      type="button"
                      className="btn sm"
                      disabled={single.keyNull || fileBusy.key}
                      onClick={() => {
                        patchSingle({ keyFile: null });
                        setFileErrors((p) => ({ ...p, key: null }));
                      }}
                    >
                      清除
                    </button>
                  )}
                </div>
              ) : (
                <textarea
                  className="textarea mono"
                  rows={2}
                  value={single.keyText}
                  disabled={single.keyNull}
                  placeholder="Key：留空 = 空字节串（0 字节）；Hex 允许空格 / 换行分隔，须偶数位 [0-9a-fA-F]；也可把文件拖到本字段"
                  onChange={(e) => patchSingle({ keyText: e.target.value })}
                />
              )}
              {fileErrors.key && (
                <span className="err">
                  {fileErrors.key.message}
                  {fileErrors.key.hint ? "（" + fileErrors.key.hint + "）" : ""}
                </span>
              )}
              {keyErr && <span className="err">{keyErr}</span>}
            </div>
            <div className="send-field" data-file-drop="send:valueFile">
              <div className="send-field-head">
                <span className="sf-label">Value</span>
                <label className="chk">
                  <input type="checkbox" checked={single.valueNull} onChange={(e) => patchSingle({ valueNull: e.target.checked })} /> Null（墓碑消息）
                </label>
                <span className="seg" role="group" aria-label="Value 输入格式">
                  <button
                    type="button"
                    className={"seg-btn" + (single.valueFormat === "string" ? " active" : "")}
                    onClick={() => patchSingle({ valueFormat: "string" })}
                  >
                    String
                  </button>
                  <button
                    type="button"
                    className={"seg-btn" + (single.valueFormat === "hex" ? " active" : "")}
                    onClick={() => patchSingle({ valueFormat: "hex" })}
                  >
                    Hex
                  </button>
                  <button
                    type="button"
                    className={"seg-btn" + (single.valueFormat === "file" ? " active" : "")}
                    title="从本地文件加载 Value 字节（≤ 16 MiB，也可把文件拖入本字段）"
                    onClick={() => patchSingle({ valueFormat: "file" })}
                  >
                    文件
                  </button>
                </span>
                <span className="sf-bytes">{valPrev.state}</span>
              </div>
              {single.valueFormat === "file" ? (
                <div className={"send-file-box" + (single.valueNull ? " disabled" : "")}>
                  <Icon name="file" />
                  {single.valueFile ? (
                    <>
                      <span className="sf-file-name mono" title={single.valueFile.path}>
                        {fileNameOf(single.valueFile.path)}
                      </span>
                      <span className="muted">
                        {fmtBytes(single.valueFile.sizeBytes)}（{fmtInt(single.valueFile.sizeBytes)} 字节）
                      </span>
                    </>
                  ) : (
                    <span className="muted">{fileBusy.value ? "正在读取文件…" : "尚未选择文件（可点击选择或把文件拖到此字段）"}</span>
                  )}
                  <span className="dv-spacer" />
                  <button type="button" className="btn sm" disabled={single.valueNull || fileBusy.value} onClick={() => void pickFile("value")}>
                    {single.valueFile ? "重新选择…" : "选择文件…"}
                  </button>
                  {single.valueFile && (
                    <button
                      type="button"
                      className="btn sm"
                      disabled={single.valueNull || fileBusy.value}
                      onClick={() => {
                        patchSingle({ valueFile: null });
                        setFileErrors((p) => ({ ...p, value: null }));
                      }}
                    >
                      清除
                    </button>
                  )}
                </div>
              ) : (
                <textarea
                  className="textarea mono"
                  rows={4}
                  value={single.valueText}
                  disabled={single.valueNull}
                  placeholder="Value：留空 = 空字节串（0 字节）；勾选 Null 发送 null（墓碑消息）；也可把文件拖到本字段"
                  onChange={(e) => patchSingle({ valueText: e.target.value })}
                />
              )}
              {fileErrors.value && (
                <span className="err">
                  {fileErrors.value.message}
                  {fileErrors.value.hint ? "（" + fileErrors.value.hint + "）" : ""}
                </span>
              )}
              {valueErr && <span className="err">{valueErr}</span>}
            </div>
            <div className="send-headers">
              <div className="send-field-head">
                <span className="sf-label">Headers</span>
                <button
                  type="button"
                  className="btn sm"
                  onClick={() => patchSingle({ headers: [...headerRows, { key: "", valueText: "", null: false, format: "string" }] })}
                >
                  <Icon name="plus" /> 添加 Header
                </button>
                <span className="muted">可增删多组 key/value；值支持 Null / String / Hex</span>
              </div>
              <div className="header-list">
                {headerRows.length === 0 ? (
                  <div className="muted header-empty">未添加 Header（可选）</div>
                ) : (
                  headerRows.map((h, i) => (
                    <div key={i} className="header-row">
                      <input
                        className="input mono"
                        placeholder="Header Key"
                        value={h.key}
                        onChange={(e) =>
                          patchSingle({ headers: headerRows.map((x, idx) => (idx === i ? { ...x, key: e.target.value } : x)) })
                        }
                      />
                      <input
                        className="input mono"
                        placeholder="Header Value"
                        value={h.valueText}
                        disabled={h.null}
                        onChange={(e) =>
                          patchSingle({ headers: headerRows.map((x, idx) => (idx === i ? { ...x, valueText: e.target.value } : x)) })
                        }
                      />
                      <label className="chk">
                        <input
                          type="checkbox"
                          checked={h.null}
                          onChange={(e) =>
                            patchSingle({ headers: headerRows.map((x, idx) => (idx === i ? { ...x, null: e.target.checked } : x)) })
                          }
                        />{" "}
                        Null
                      </label>
                      <select
                        className="select sm"
                        title="Header 值输入格式"
                        value={h.format}
                        onChange={(e) =>
                          patchSingle({
                            headers: headerRows.map((x, idx) => (idx === i ? { ...x, format: e.target.value as "string" | "hex" } : x)),
                          })
                        }
                      >
                        <option value="string">String</option>
                        <option value="hex">Hex</option>
                      </select>
                      <button
                        type="button"
                        className="icon-btn"
                        title="删除该 Header"
                        onClick={() => patchSingle({ headers: headerRows.filter((_, idx) => idx !== i) })}
                      >
                        <Icon name="trash" />
                      </button>
                    </div>
                  ))
                )}
              </div>
              {headerErr && <span className="err">{headerErr}</span>}
            </div>
            <div className="send-preview" aria-label="发送前预览">
              <div className="send-preview-title">发送前预览</div>
              <div className="pv-line">
                <span className="pv-k">目标</span>
                <span className="pv-v">
                  Topic <b className="mono">{topic}</b> · 目标 <b>{targetLabel}</b>
                </span>
              </div>
              <div className="pv-item">
                <div className="pv-line">
                  <span className="pv-k">Key</span>
                  <span className="pv-state">{keyPrev.state}</span>
                  <span className="pv-mode">{keyPrev.formatLabel}</span>
                </div>
                <pre className="pv-summary">{keyPrev.summary}</pre>
              </div>
              <div className="pv-item">
                <div className="pv-line">
                  <span className="pv-k">Value</span>
                  <span className="pv-state">{valPrev.state}</span>
                  <span className="pv-mode">{valPrev.formatLabel}</span>
                </div>
                <pre className="pv-summary">{valPrev.summary}</pre>
              </div>
              <div className="pv-line">
                <span className="pv-k">Headers</span>
                <span className="pv-v">{headerRows.length} 项</span>
              </div>
            </div>
          </div>
        ) : (
          <div className="send-panel">
            <div className="batch-controls">
              <label className="field-inline">
                模式{" "}
                <select className="select" value={batch.mode} onChange={(e) => setBatch({ ...batch, mode: e.target.value as BatchState["mode"] })}>
                  <option value="key_value">Key+Value</option>
                  <option value="key_only">仅 Key</option>
                  <option value="value_only">仅 Value</option>
                </select>
              </label>
              <label className="field-inline">
                分隔符{" "}
                <input
                  className="input mono"
                  maxLength={1}
                  style={{ width: 56, textAlign: "center" }}
                  value={batch.delimiter}
                  onChange={(e) => setBatch({ ...batch, delimiter: e.target.value })}
                />
              </label>
              <label className="field-inline">
                Key 格式{" "}
                <select className="select" value={batch.keyFormat} onChange={(e) => setBatch({ ...batch, keyFormat: e.target.value as "string" | "hex" })}>
                  <option value="string">String</option>
                  <option value="hex">Hex</option>
                </select>
              </label>
              <label className="field-inline">
                Value 格式{" "}
                <select className="select" value={batch.valueFormat} onChange={(e) => setBatch({ ...batch, valueFormat: e.target.value as "string" | "hex" })}>
                  <option value="string">String</option>
                  <option value="hex">Hex</option>
                </select>
              </label>
              <span className="dv-spacer" />
              <button type="button" className="btn sm" disabled={batchImporting} title="从 UTF-8 文本 / CSV 文件导入多行内容（≤ 4 MiB，也可把文件拖入下方输入框）" onClick={() => void pickBatchFile()}>
                <Icon name={batchImporting ? "refresh" : "file"} className={batchImporting ? "spin" : undefined} /> {batchImporting ? "导入中…" : "从文件导入…"}
              </button>
              <span className="muted">
                共 {batch.text.split(/\r?\n/).length} 行（忽略空行后 {batch.text.split(/\r?\n/).filter((l) => l.trim() !== "").length} 行，上限 10,000 行）
              </span>
            </div>
            {pendingImport && (
              <div className="banner warn sm">
                <div className="banner-main">
                  <Icon name="warning" /> 导入「{fileNameOf(pendingImport)}」将覆盖下方多行文本框中的已有内容（
                  {batch.text.split(/\r?\n/).filter((l) => l.trim() !== "").length} 行非空），是否继续？
                </div>
                <div className="banner-actions">
                  <button type="button" className="btn sm" disabled={batchImporting} onClick={() => void runImportBatch(pendingImport)}>
                    覆盖并导入
                  </button>
                  <button type="button" className="btn sm" onClick={() => setPendingImport(null)}>
                    取消
                  </button>
                </div>
              </div>
            )}
            {batchImportErr && (
              <div className="banner error sm">
                <div className="banner-main">
                  <b>
                    <Icon name="warning" /> 导入失败：{batchImportErr.message}
                  </b>
                  {batchImportErr.hint && <div className="banner-sub">建议：{batchImportErr.hint}</div>}
                  {batchImportErr.code && <div className="banner-sub mono">错误码：{batchImportErr.code}</div>}
                </div>
              </div>
            )}
            <textarea
              className="textarea mono"
              data-file-drop="send:batchText"
              rows={9}
              value={batch.text}
              placeholder={'每行一条，最多 10,000 行；空行忽略。Key+Value 模式按首个分隔符切分（value 中允许再出现分隔符）。\n可将 .txt / .csv 文本文件拖入本输入框导入（≤ 4 MiB，需 UTF-8 编码）。\n示例：\norder-1008,{"orderId":1008,"status":"CREATED"}\norder-1009,{"orderId":1009,"status":"CREATED"}'}
              onChange={(e) => {
                setBatch({ ...batch, text: e.target.value });
                setBatchImportInfo(null);
              }}
            />
            <div className="send-validation">
              {batchImportInfo && (
                <span className="ok-text" style={{ marginRight: 10 }}>
                  <Icon name="check" /> 已从 {batchImportInfo.name} 导入（{fmtBytes(batchImportInfo.sizeBytes)}）
                </span>
              )}
              {batchVal && batchVal.ok && (
                <span className="ok-text">
                  <Icon name="check" /> 校验结果：{batchVal.total} 行有效，可发送
                </span>
              )}
              {batchVal && !batchVal.ok && (
                <>
                  <div className="fail-text">
                    <Icon name="warning" /> 校验未通过（{batchVal.errors.length} 处错误）— 任一行失败将整体不发送并指出行号
                  </div>
                  <ul className="err-list">
                    {batchVal.errors.slice(0, 5).map((er, i) => (
                      <li key={i}>{er.message}</li>
                    ))}
                    {batchVal.errors.length > 5 && <li>… 其余 {batchVal.errors.length - 5} 处</li>}
                  </ul>
                </>
              )}
            </div>
          </div>
        )}

        {resultNode}
        <div className="send-footnote">
          可靠性默认值：acks=all · 幂等生产者启用 · 发送超时 30s（可配）· 发送完成后不自动刷新列表 · 关闭对话框即丢弃输入与发送上下文
        </div>
      </div>
    </Modal>
  );
}
