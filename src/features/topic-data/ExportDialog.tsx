// OPT-04 多选导出对话框：格式三选一（KMB1/CSV/JSON）+ 条数/负载摘要 + 原生另存为 → messages_export。
import { useState } from "react";
import { appStore, type ExportDialogRequest } from "../../app/store";
import { Icon } from "../../app/icons";
import { Modal } from "../../app/ui";
import { fmtBytes, fmtInt } from "../../app/utils";
import { pickSaveFile, type FileFilter } from "../../app/nativeDialogs";
import { ipc, toKmError } from "../../ipc/client";
import type { ExportFormat, KmError } from "../../ipc/client";

const FORMATS: { id: ExportFormat; label: string; ext: string; desc: string; filters: FileFilter[] }[] = [
  {
    id: "raw_bundle",
    label: "原样字节包（KMB1）",
    ext: "bin",
    desc: "自定义二进制容器（魔数 KMB1）：每条含 partition/offset/timestampMs/timestampType、Key/Value 是否 null 与原始字节、Headers；不压缩不填充。",
    filters: [
      { name: "KMB1 字节包 (*.bin)", extensions: ["bin"] },
      { name: "所有文件", extensions: ["*"] },
    ],
  },
  {
    id: "csv",
    label: "CSV",
    ext: "csv",
    desc: "表头 partition,offset,timestampMs,timestampType,keyEncoding,key,valueEncoding,value,headers；RFC 4180 转义、CRLF；encoding 为 null / text / hex（hex 大写无分隔符）。",
    filters: [
      { name: "CSV 文件 (*.csv)", extensions: ["csv"] },
      { name: "所有文件", extensions: ["*"] },
    ],
  },
  {
    id: "json",
    label: "JSON",
    ext: "json",
    desc: "顶层数组：每条含 partition、offset（字符串）、timestampMs、timestampType、key/value/headers（{ encoding, data }，encoding 为 null / text / hex）。",
    filters: [
      { name: "JSON 文件 (*.json)", extensions: ["json"] },
      { name: "所有文件", extensions: ["*"] },
    ],
  },
];

export function ExportDialog({ data }: { data: ExportDialogRequest }) {
  const sep = data.dir.includes("\\") ? "\\" : "/";
  const baseDir = data.dir ? data.dir.replace(/[\\/]+$/, "") + sep : "";
  const pathFor = (fmt: ExportFormat): string => {
    const f = FORMATS.find((x) => x.id === fmt) ?? FORMATS[0];
    return baseDir + data.baseName + "." + f.ext;
  };
  const [format, setFormat] = useState<ExportFormat>("raw_bundle");
  const [path, setPath] = useState(() => pathFor("raw_bundle"));
  const [pathTouched, setPathTouched] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<KmError | string | null>(null);
  const curFmt = FORMATS.find((x) => x.id === format) ?? FORMATS[0];

  const close = () => {
    if (!busy) appStore.closeDialog();
  };

  const changeFormat = (fmt: ExportFormat) => {
    setFormat(fmt);
    setError(null);
    if (!pathTouched) setPath(pathFor(fmt));
  };

  const browse = async () => {
    if (busy) return;
    try {
      const picked = await pickSaveFile({
        title: "选择导出文件",
        defaultPath: path.trim() || pathFor(format),
        filters: curFmt.filters,
      });
      if (picked) {
        setPath(picked);
        setPathTouched(true);
        setError(null);
      }
    } catch (e) {
      setError("打开保存对话框失败：" + toKmError(e).message);
    }
  };

  const runExport = async () => {
    if (busy) return;
    const p = path.trim();
    if (!p) {
      setError("导出路径不能为空");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      const res = await ipc.messagesExport({ dataset_id: data.datasetId, indices: data.indices, format, path: p });
      appStore.closeDialog();
      const trunc = res.datasetTruncated
        ? "；仅导出已加载的 " + fmtInt(data.totalLoaded) + " 条（数据集受 64 MiB 预算截断，可调小条数重新拉取）"
        : "";
      appStore.toast(
        "已导出 " + fmtInt(res.recordCount) + " 条（" + fmtBytes(res.bytesWritten) + "，" + fmtInt(res.bytesWritten) + " 字节）→ " + res.path + trunc,
        res.datasetTruncated ? "warn" : "success",
      );
    } catch (e) {
      setError(toKmError(e));
      setBusy(false);
    }
  };

  const errObj = typeof error === "string" ? { message: error, hint: null as string | null | undefined, code: "" } : error;

  return (
    <Modal
      title={"导出消息 — " + data.topic}
      width={620}
      onClose={close}
      footer={
        <>
          <span className="foot-spacer" />
          <button type="button" className="btn" disabled={busy} onClick={close}>
            取消
          </button>
          <button type="button" className="btn primary" disabled={busy} onClick={() => void runExport()}>
            <Icon name={busy ? "refresh" : "save"} className={busy ? "spin" : undefined} /> {busy ? "导出中…" : "导出"}
          </button>
        </>
      }
    >
      <div className="form">
        <div className="export-summary">
          <div>
            <span className="export-k">导出条数</span>
            <b>{fmtInt(data.indices.length)}</b>
            <span className="muted">
              {data.indices.length === data.totalLoaded ? "（已加载全部）" : "（从已加载 " + fmtInt(data.totalLoaded) + " 条中选取）"} · 仅导出已加载结果，不重新拉取 Kafka
            </span>
          </div>
          <div>
            <span className="export-k">原始负载合计</span>
            <b>{fmtBytes(data.payloadBytes)}</b>
            <span className="muted">（Σ Key + Value + Headers 值原始字节；最终文件大小以导出结果为准）</span>
          </div>
        </div>
        {data.datasetTruncated && (
          <div className="banner warn sm">
            <Icon name="warning" /> 该数据集已触及 64 MiB 内存预算并被截断：仅导出已加载的 {fmtInt(data.totalLoaded)} 条（可调小条数重新拉取）。
          </div>
        )}
        <div className="field">
          <span className="field-label">导出格式</span>
          <div className="export-formats" role="radiogroup" aria-label="导出格式">
            {FORMATS.map((f) => (
              <label key={f.id} className={"export-format" + (format === f.id ? " active" : "")}>
                <input type="radio" name="export-format" checked={format === f.id} disabled={busy} onChange={() => changeFormat(f.id)} />
                <div className="export-format-body">
                  <div className="export-format-title">
                    {f.label} <span className="mono muted">*.{f.ext}</span>
                  </div>
                  <div className="export-format-desc">{f.desc}</div>
                </div>
              </label>
            ))}
          </div>
        </div>
        <div className="field">
          <span className="field-label">目标路径（含文件名）</span>
          <div className="input-group">
            <input
              className="input mono"
              value={path}
              disabled={busy}
              placeholder="点击「另存为…」或输入绝对路径"
              aria-label="导出目标路径"
              onChange={(e) => {
                setPath(e.target.value);
                setPathTouched(true);
                setError(null);
              }}
            />
            <button type="button" className="btn" disabled={busy} onClick={() => void browse()}>
              另存为…
            </button>
          </div>
          <span className="hint">默认文件名 {data.baseName}.{curFmt.ext}；写入先落临时文件再原子替换；取消原生对话框不改动路径。</span>
        </div>
        {errObj && (
          <div className="banner error">
            <div className="banner-main">
              <b>
                <Icon name="warning" /> {errObj.message}
              </b>
              {errObj.hint && <div className="banner-sub">建议：{errObj.hint}</div>}
              {errObj.code && <div className="banner-sub mono">错误码：{errObj.code}</div>}
            </div>
          </div>
        )}
      </div>
    </Modal>
  );
}
