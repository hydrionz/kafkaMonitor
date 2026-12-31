// 平台化窗口顶部栏（无边框自定义标题栏）：
//  - Windows / Linux：无边框窗口 + 右侧 Windows 风格窗口按钮（最小化 / 最大化-还原 / 关闭），整条顶栏为 data-tauri-drag-region 拖拽区
//  - macOS：Backend 启用原生标题栏 Overlay（decorations:true, titleBarStyle:"Overlay"）；前端不渲染任何自定义窗口按钮，
//    仅顶栏左侧留出约 78px 原生交通灯空位并保留拖拽区
//  - 双击顶栏空白/标题区调用 getCurrentWindow().toggleMaximize()（按钮不触发）；最大化状态共享 store 联动按钮 glyph 与缩放手柄
//  - Windows/Linux 四周不可见 resize 手柄调用 startResizeDragging（macOS 使用原生窗口边缘缩放，不渲染）
import { useSyncExternalStore } from "react";
import type { MouseEvent as ReactMouseEvent } from "react";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { appStore, useAppState } from "./store";
import { Icon } from "./icons";
import { resolveTheme } from "./theme";
import { toKmError } from "../ipc/client";
import appIconUrl from "../assets/app-icon.svg";

type Win = ReturnType<typeof getCurrentWindow>;
type ResizeDir = "East" | "North" | "NorthEast" | "NorthWest" | "South" | "SouthEast" | "SouthWest" | "West";

/** macOS 判定（按需求：navigator.userAgent 含 Mac）。macOS 不渲染自定义窗口按钮。 */
export const IS_MAC = typeof navigator !== "undefined" && /Mac/i.test(navigator.userAgent || "");

function currentWin(): Win | null {
  try {
    if (typeof window !== "undefined" && "__TAURI_INTERNALS__" in window) return getCurrentWindow();
  } catch {
    /* 非 Tauri 环境（浏览器预览）：不调用窗口 API */
  }
  return null;
}

// 模块级共享窗口状态：TopBar / App / ResizeHandles 共用同一份最大化状态
let windowMaximized = false;
const windowUiListeners = new Set<() => void>();
let syncWindowState: () => void = () => undefined;
let windowSyncWired = false;

function setWindowMaximized(next: boolean): void {
  if (next === windowMaximized) return;
  windowMaximized = next;
  windowUiListeners.forEach((cb) => cb());
}

function ensureWindowSync(): void {
  if (windowSyncWired || typeof window === "undefined") return;
  windowSyncWired = true;
  const win = currentWin();
  const sync = () => {
    if (!win) return;
    void win
      .isMaximized()
      .then((v) => setWindowMaximized(v))
      .catch(() => undefined);
  };
  syncWindowState = sync;
  if (win) {
    win
      .onResized(() => sync())
      .catch(() => undefined);
  }
  window.addEventListener("resize", sync);
  sync();
}

/** 订阅窗口最大化状态；refresh 用于主动重新查询（toggleMaximize 后调用，保证状态即时联动）。 */
export function useWindowState(): { maximized: boolean; refresh: () => void } {
  useSyncExternalStore(
    (cb) => {
      ensureWindowSync();
      windowUiListeners.add(cb);
      return () => {
        windowUiListeners.delete(cb);
      };
    },
    () => windowMaximized,
    () => windowMaximized,
  );
  return { maximized: windowMaximized, refresh: () => syncWindowState() };
}

/** Windows 风格窗口按钮图标（— / □ / ❐ / ✕），16px 网格内 11px 线形。 */
function WinGlyph({ kind }: { kind: "min" | "max" | "restore" | "close" }) {
  const common = {
    viewBox: "0 0 12 12",
    width: 11,
    height: 11,
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 1.1,
    strokeLinecap: "butt" as const,
    strokeLinejoin: "miter" as const,
    "aria-hidden": true,
  };
  if (kind === "min") {
    return (
      <svg {...common}>
        <path d="M1.5 6h9" />
      </svg>
    );
  }
  if (kind === "max") {
    return (
      <svg {...common}>
        <rect x="1.7" y="1.7" width="8.6" height="8.6" rx="0.5" />
      </svg>
    );
  }
  if (kind === "restore") {
    return (
      <svg {...common}>
        <rect x="1.5" y="3.7" width="6.8" height="6.8" rx="0.6" />
        <path d="M4 3.7V2.3a.6.6 0 0 1 .6-.6h5.1a.6.6 0 0 1 .6.6v5.1a.6.6 0 0 1-.6.6H8.3" />
      </svg>
    );
  }
  return (
    <svg {...common} strokeLinecap="round">
      <path d="M1.8 1.8l8.4 8.4M10.2 1.8l-8.4 8.4" />
    </svg>
  );
}

export function TopBar() {
  const st = useAppState();
  const { maximized, refresh } = useWindowState();

  const minimize = () => {
    const w = currentWin();
    if (w) void w.minimize().catch(() => undefined);
  };
  const toggleMax = () => {
    const w = currentWin();
    if (w) {
      void w
        .toggleMaximize()
        .then(() => refresh())
        .catch(() => undefined);
    }
  };
  const closeWin = () => {
    const w = currentWin();
    if (w) void w.close().catch(() => undefined);
  };

  const onBarDoubleClick = (e: ReactMouseEvent<HTMLElement>) => {
    if ((e.target as HTMLElement).closest("button, input, select, textarea, a")) return;
    toggleMax();
  };

  const resolvedTheme = resolveTheme(st.settings?.theme);
  const toggleTheme = () => {
    const next = resolvedTheme === "dark" ? "light" : "dark";
    void appStore.updateSettings({ theme: next }).catch((e) => appStore.toast("切换主题失败：" + toKmError(e).message, "error"));
  };

  return (
    <header id="topbar" className={IS_MAC ? "is-mac" : "is-win"} data-tauri-drag-region onDoubleClick={onBarDoubleClick}>
      {IS_MAC && <div className="topbar-mac-space" data-tauri-drag-region aria-hidden="true" />}

      <div className="topbar-brand" data-tauri-drag-region>
        <img className="brand-logo" src={appIconUrl} alt="" aria-hidden="true" />
        <span className="brand-name" data-tauri-drag-region>
          Kafka Monitor
        </span>
      </div>

      <div className="topbar-drag" data-tauri-drag-region aria-hidden="true" />

      <div className="topbar-right">
        {st.info && (
          <span className="titlebar-version" data-tauri-drag-region>
            v{st.info.version}
          </span>
        )}
        <span className="topbar-divider" aria-hidden="true" />
        <button
          type="button"
          className="btn icon"
          title={resolvedTheme === "dark" ? "切换到浅色主题" : "切换到深色主题"}
          aria-label={resolvedTheme === "dark" ? "切换到浅色主题" : "切换到深色主题"}
          onClick={toggleTheme}
        >
          <Icon name={resolvedTheme === "dark" ? "sun" : "moon"} />
        </button>
        <button
          type="button"
          className="btn icon"
          title="快捷键 (F1)"
          aria-label="快捷键"
          onClick={() => appStore.openDialog({ kind: "shortcuts" })}
        >
          <Icon name="keyboard" />
        </button>
        <button
          type="button"
          className="btn icon"
          title="设置"
          aria-label="设置"
          onClick={() => appStore.openDialog({ kind: "settings" })}
        >
          <Icon name="gear" />
        </button>
      </div>

      {!IS_MAC && (
        <div className="window-controls" role="group" aria-label="窗口控制">
          <button type="button" className="wbtn wbtn-min" title="最小化" aria-label="最小化" onClick={minimize}>
            <span className="wbtn-glyph">
              <WinGlyph kind="min" />
            </span>
          </button>
          <button
            type="button"
            className="wbtn wbtn-max"
            title={maximized ? "还原" : "最大化"}
            aria-label={maximized ? "还原窗口" : "最大化"}
            onClick={toggleMax}
          >
            <span className="wbtn-glyph">
              <WinGlyph kind={maximized ? "restore" : "max"} />
            </span>
          </button>
          <button type="button" className="wbtn wbtn-close" title="关闭" aria-label="关闭窗口" onClick={closeWin}>
            <span className="wbtn-glyph">
              <WinGlyph kind="close" />
            </span>
          </button>
        </div>
      )}
    </header>
  );
}

const RESIZE_DIRS: { dir: ResizeDir; cls: string }[] = [
  { dir: "North", cls: "rh-n" },
  { dir: "South", cls: "rh-s" },
  { dir: "East", cls: "rh-e" },
  { dir: "West", cls: "rh-w" },
  { dir: "NorthEast", cls: "rh-ne" },
  { dir: "NorthWest", cls: "rh-nw" },
  { dir: "SouthEast", cls: "rh-se" },
  { dir: "SouthWest", cls: "rh-sw" },
];

/** 无边框窗口缩放手柄（仅 Windows/Linux）：贴边 4px / 四角 10px；最大化时隐藏。 */
export function ResizeHandles() {
  const { maximized } = useWindowState();
  if (IS_MAC || maximized || !currentWin()) return null;
  return (
    <div className="resize-layer" aria-hidden="true">
      {RESIZE_DIRS.map(({ dir, cls }) => (
        <div
          key={cls}
          className={"resize-handle " + cls}
          onMouseDown={(e) => {
            if (e.button !== 0) return;
            e.preventDefault();
            const w = currentWin();
            if (w) void w.startResizeDragging(dir).catch(() => undefined);
          }}
        />
      ))}
    </div>
  );
}
