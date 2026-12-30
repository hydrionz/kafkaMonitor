// 通用格式化与字节/文本工具

export function pad(n: number, w = 2): string {
  return String(n).padStart(w, "0");
}

export function uuid(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") return crypto.randomUUID();
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === "x" ? r : (r & 0x3) | 0x8).toString(16);
  });
}

export function fmtInt(v: string | number | null | undefined): string {
  if (v === null || v === undefined) return "-";
  const s = String(v);
  if (!/^-?\d+$/.test(s)) return s;
  return s.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
}

export function fmtBytes(n: number | null | undefined): string {
  if (n === null || n === undefined) return "-";
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
  return (n / (1024 * 1024)).toFixed(2) + " MiB";
}

export function fmtTs(ms: number, format: string): string {
  const d = new Date(ms);
  if (format === "iso") return d.toISOString();
  if (format === "HH:mm:ss.SSS") {
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds()) + "." + pad(d.getMilliseconds(), 3);
  }
  return (
    d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + " " +
    pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds()) + "." + pad(d.getMilliseconds(), 3)
  );
}

/** 本地时间 → datetime-local 输入框格式（YYYY-MM-DDTHH:mm:ss） */
export function toDatetimeLocal(ms: number): string {
  const d = new Date(ms);
  return (
    d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + "T" +
    pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds())
  );
}

export function tsTypeLabel(t: string): string {
  return t === "create" ? "CreateTime" : t === "append" ? "LogAppendTime" : "时间类型未知";
}

export function shorten(s: string, n: number): string {
  return s.length > n ? s.slice(0, n) + "…" : s;
}

export type HexParse = { ok: true; bytes: Uint8Array } | { ok: false; reason: string };

/** 发送侧 Hex 输入解析（BR-S02）：允许空白分隔，去分隔符后须偶数位且仅含 [0-9a-fA-F]。 */
export function parseHexInput(text: string): HexParse {
  const c = String(text ?? "").replace(/\s+/g, "");
  if (c.length % 2 !== 0) return { ok: false, reason: "Hex 需偶数位十六进制字符（当前 " + c.length + " 位）" };
  if (!/^[0-9a-fA-F]*$/.test(c)) return { ok: false, reason: "Hex 仅允许 0-9 / a-f 字符（去空白后含非法字符）" };
  const bytes = new Uint8Array(c.length / 2);
  for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(c.substr(i * 2, 2), 16);
  return { ok: true, bytes };
}

/** "0x.." 文本 → 大写空格分隔 Hex 预览（用于把文本预览转换为 Hex 显示）。 */
export function hexOfText(text: string, maxBytes?: number): { hex: string; more: boolean } {
  const bytes = new TextEncoder().encode(text);
  const sub = maxBytes != null && bytes.length > maxBytes ? bytes.subarray(0, maxBytes) : bytes;
  const out: string[] = [];
  for (let i = 0; i < sub.length; i++) out.push(sub[i].toString(16).padStart(2, "0").toUpperCase());
  return { hex: out.join(" "), more: bytes.length > sub.length };
}

export function byteLen(format: "string" | "hex", text: string): { label: string; bad: boolean } {
  if (format === "hex") {
    const r = parseHexInput(text);
    if (!r.ok) return { label: "格式错误（" + r.reason.replace(/^Hex /, "") + "）", bad: true };
    return { label: r.bytes.length + " 字节", bad: false };
  }
  return { label: new TextEncoder().encode(String(text ?? "")).length + " 字节", bad: false };
}

export function debounce<A extends unknown[]>(fn: (...args: A) => void, ms: number): (...args: A) => void {
  let t: ReturnType<typeof setTimeout> | null = null;
  return (...args: A) => {
    if (t) clearTimeout(t);
    t = setTimeout(() => {
      t = null;
      fn(...args);
    }, ms);
  };
}
