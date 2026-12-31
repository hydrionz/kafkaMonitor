// 原生文件对话框（@tauri-apps/plugin-dialog）：只取绝对路径，读写仍由后端命令执行；取消返回 null。
import { open, save } from "@tauri-apps/plugin-dialog";

export type FileFilter = { name: string; extensions: string[] };

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

export async function pickOpenFile(opts: { title?: string; filters?: FileFilter[] }): Promise<string | null> {
  if (!isTauriRuntime()) return window.prompt(opts.title ?? "输入文件完整路径") || null;
  const r = await open({ title: opts.title, multiple: false, directory: false, filters: opts.filters });
  return typeof r === "string" ? r : null;
}

export async function pickSaveFile(opts: { title?: string; defaultPath?: string; filters?: FileFilter[] }): Promise<string | null> {
  if (!isTauriRuntime()) return window.prompt(opts.title ?? "输入保存路径", opts.defaultPath ?? "") || null;
  const r = await save({ title: opts.title, defaultPath: opts.defaultPath, filters: opts.filters });
  return typeof r === "string" ? r : null;
}
