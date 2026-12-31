// 发送侧本地即时校验（前端仅为即时反馈，后端会重新校验；规则对齐 02 §5.4 validating(local) 与 BR-S01~S03 / EX-14）
import { parseHexInput } from "../../app/utils";
import type { BinaryInput, SingleSendRequest } from "../../ipc/client";

export type FieldError = { field: string; message: string };
export type SingleValidation = { ok: boolean; errors: FieldError[] };
export type BatchError = { lineNo: number | null; field: string; message: string };
export type BatchValidation = { ok: boolean; total: number; errors: BatchError[] };

export function validateSingleInput(req: Pick<SingleSendRequest, "key" | "value" | "headers">): SingleValidation {
  const errors: FieldError[] = [];
  const check = (bin: BinaryInput, field: string, label: string): void => {
    if (bin.isNull) return;
    if (bin.format === "hex") {
      const r = parseHexInput(bin.text);
      if (!r.ok) errors.push({ field, message: label + "：" + r.reason });
    } else if (bin.format === "file" && !bin.fileId) {
      errors.push({ field, message: label + "：尚未选择文件（点击「选择文件…」或把文件拖入该字段）" });
    }
  };
  check(req.key, "key", "Key");
  check(req.value, "value", "Value");
  req.headers.forEach((h, i) => {
    const label = "Header #" + (i + 1);
    if (!h.key || !h.key.trim()) errors.push({ field: "header" + i, message: label + "：Key 不能为空" });
    if (!h.value.isNull && h.value.format === "hex") {
      const r = parseHexInput(h.value.text);
      if (!r.ok) errors.push({ field: "header" + i, message: label + " 值：" + r.reason });
    }
  });
  return { ok: errors.length === 0, errors };
}

export function validateBatchInput(req: {
  mode: "key_value" | "key_only" | "value_only";
  delimiter: string;
  keyFormat: "string" | "hex";
  valueFormat: "string" | "hex";
  lines: string;
}): BatchValidation {
  const out: BatchValidation = { ok: false, total: 0, errors: [] };
  const delimiter = String(req.delimiter ?? "");
  if (delimiter.length !== 1) {
    out.errors.push({ lineNo: null, field: "delimiter", message: "分隔符必须为单个字符" });
    return out;
  }
  const rawLines = String(req.lines ?? "").split(/\r?\n/);
  const items: { lineNo: number; line: string }[] = [];
  rawLines.forEach((line, i) => {
    if (line.trim() === "") return;
    items.push({ lineNo: i + 1, line });
  });
  out.total = items.length;
  if (!items.length) {
    out.errors.push({ lineNo: null, field: "lines", message: "请输入至少一行内容（空行会被忽略）" });
    return out;
  }
  if (items.length > 10000) {
    out.errors.push({ lineNo: null, field: "lines", message: "超过单次上限 10,000 行（当前 " + items.length + " 行），请分批发送" });
    return out;
  }
  items.forEach((it) => {
    let keyText = "";
    let valText = "";
    if (req.mode === "key_value") {
      const idx = it.line.indexOf(delimiter);
      if (idx < 0) {
        out.errors.push({
          lineNo: it.lineNo,
          field: "line",
          message: "第 " + it.lineNo + " 行：未找到分隔符「" + delimiter + "」（Key+Value 模式需要 key" + delimiter + "value）",
        });
        return;
      }
      keyText = it.line.slice(0, idx);
      valText = it.line.slice(idx + delimiter.length);
    } else if (req.mode === "key_only") {
      keyText = it.line;
    } else {
      valText = it.line;
    }
    if (req.keyFormat === "hex") {
      const r = parseHexInput(keyText);
      if (!r.ok) out.errors.push({ lineNo: it.lineNo, field: "key", message: "第 " + it.lineNo + " 行 Key：" + r.reason });
    }
    if (req.valueFormat === "hex") {
      const r = parseHexInput(valText);
      if (!r.ok) out.errors.push({ lineNo: it.lineNo, field: "value", message: "第 " + it.lineNo + " 行 Value：" + r.reason });
    }
  });
  out.ok = out.errors.length === 0;
  return out;
}
