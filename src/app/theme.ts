// OPT-07 主题：Settings.theme（light|dark|system，持久化于 settings.json）；system 跟随 prefers-color-scheme。
import type { Theme } from "../ipc/client";

export function resolveTheme(theme: Theme | null | undefined): "light" | "dark" {
  if (theme === "light" || theme === "dark") return theme;
  return typeof window !== "undefined" && window.matchMedia?.("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

export function applyTheme(theme: Theme | null | undefined): void {
  document.documentElement.dataset.theme = resolveTheme(theme);
}
