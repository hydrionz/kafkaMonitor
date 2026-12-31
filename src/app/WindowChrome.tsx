// 无边框窗口自定义标题栏：
//  - 顶栏整体为 data-tauri-drag-region 可拖拽区（双击空白/标题区域切换最大化，按钮不触发）
//  - 左上角 macOS 交通灯（红/黄/绿，hover 显示 ×/−/+，失焦转灰），调用 @tauri-apps/api/window
//  - 四边 + 四角不可见 resize 手柄（调用 startResizeDragging）用于无边框窗口缩放
//  - 最大化状态通过 isMaximized() + onResized（以及 DOM resize）联动，绿色按钮 glyph 随之切换
import { useSyncExternalStore } from "react";
import type { MouseEvent as ReactMouseEvent } from "react";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { appStore, useAppState } from "./store";
import { Icon } from "./icons";
import appIconUrl from "../assets/app-icon.svg";

type Win = ReturnType<typeof getCurrentWindow>;
type ResizeDir = "East" | "North" | "NorthEast" | "NorthWest" | "South" | "SouthEast" | "SouthWest" | "West";

function currentWin(): Win | null {
  try {
    if (typeof window !== "undefined" && "__TAURI_INTERNALS__" in window) return getCurrentWindow();
  } catch {
    /* 非 Tauri 环境（浏览器预览）：不调用窗口 API */
  }
  return null;
}

// 模块级共享窗口状态：TopBar / App / ResizeHandles 共用同一份最大化与焦点状态
type WindowUiState = { maximized: boolean; focused: boolean };
let windowUi: WindowUiState = { maximized: false, focused: true };
const windowUiListeners = new Set<() => void>();
let syncWindowState: () => void = () => undefined;
let windowSyncWired = false;

function setWindowUi(patch: Partial<WindowUiState>): void {
  const next = { ...windowUi, ...patch };
  if (next.maximized === windowUi.maximized && next.focused === windowUi.focused) return;
  windowUi = next;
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
      .then((v) => setWindowUi({ maximized: v }))
      .catch(() => undefined);
  };
  syncWindowState = sync;
  if (win) {
    win
      .onResized(() => sync())
      .catch(() => undefined);
  }
  window.addEventListener("resize", sync);
  window.addEventListener("focus", () => setWindowUi({ focused: true }));
  window.addEventListener("blur", () => setWindowUi({ focused: false }));
  sync();
}

/** 订阅窗口最大化状态与焦点状态（失焦时交通灯转灰）；refresh 用于主动重新查询最大化状态。 */
export function useWindowState(): { maximized: boolean; focused: boolean; refresh: () => void } {
  useSyncExternalStore(
    (cb) => {
      ensureWindowSync();
      windowUiListeners.add(cb);
      return () => {
        windowUiListeners.delete(cb);
      };
    },
    () => windowUi,
    () => windowUi,
  );
  return { maximized: windowUi.maximized, focused: windowUi.focused, refresh: () => syncWindowState() };
}

function Glyph({ kind, maximized }: { kind: "close" | "min" | "max"; maximized?: boolean }) {
  const common = {
    viewBox: "0 0 8 8",
    width: 8,
    height: 8,
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 1.1,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
    "aria-hidden": true,
  };
  if (kind === "close") {
    return (
      <svg {...common}>
        <path d="M1.6 1.6l4.8 4.8M6.4 1.6L1.6 6.4" />
      </svg>
    );
  }
  if (kind === "min") {
    return (
      <svg {...common}>
        <path d="M1.2 4h5.6" />
      </svg>
    );
  }
  if (maximized) {
    return (
      <svg {...common}>
        <rect x="1.1" y="2.9" width="4" height="4" rx="0.7" />
        <path d="M2.9 1.1h4v4" />
      </svg>
    );
  }
  return (
    <svg {...common}>
      <path d="M4 1.2v5.6M1.2 4h5.6" />
    </svg>
  );
}

export function TopBar() {
  const st = useAppState();
  const { maximized, focused, refresh } = useWindowState();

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

  return (
    <header id="topbar" data-tauri-drag-region onDoubleClick={onBarDoubleClick}>
      <div className={"traffic-lights" + (focused ? "" : " inactive")} role="group" aria-label="窗口控制">
        <button type="button" className="tl tl-close" aria-label="关闭窗口" title="关闭" onClick={closeWin}>
          <span className="tl-glyph">
            <Glyph kind="close" />
          </span>
        </button>
        <button type="button" className="tl tl-min" aria-label="最小化" title="最小化" onClick={minimize}>
          <span className="tl-glyph">
            <Glyph kind="min" />
          </span>
        </button>
        <button
          type="button"
          className="tl tl-max"
          aria-label={maximized ? "还原窗口" : "最大化"}
          title={maximized ? "还原窗口（双击标题栏）" : "最大化（双击标题栏）"}
          onClick={toggleMax}
        >
          <span className="tl-glyph">
            <Glyph kind="max" maximized={maximized} />
          </span>
        </button>
      </div>

      <div className="topbar-brand" data-tauri-drag-region>
        <img className="brand-logo" src={appIconUrl} alt="" aria-hidden="true" />
        <span className="brand-name" data-tauri-drag-region>
          Kafka Monitor
        </span>
        <span className="brand-sub" data-tauri-drag-region>
          Kafka 开发调试客户端
        </span>
      </div>

      <div className="topbar-actions">
        <button type="button" className="btn primary" onClick={() => appStore.openDialog({ kind: "connection" })}>
          <Icon name="plus" /> 新建连接
        </button>
        <button type="button" className="btn" title="刷新当前页面与树（F5）" onClick={() => appStore.refreshActive()}>
          <Icon name="refresh" /> 刷新
        </button>
      </div>

      <div className="topbar-drag" data-tauri-drag-region aria-hidden="true" />

      <div className="topbar-right">
        {st.info && (
          <span className="titlebar-version" data-tauri-drag-region>
            v{st.info.version}
          </span>
        )}
        <span className="topbar-divider" aria-hidden="true" />
        <button type="button" className="btn" onClick={() => appStore.openDialog({ kind: "settings" })}>
          <Icon name="gear" /> 设置
        </button>
      </div>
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

/** 无边框窗口缩放：贴边 4px 的不可见手柄 + 四角 10px；最大化时隐藏。 */
export function ResizeHandles() {
  const { maximized } = useWindowState();
  if (!currentWin() || maximized) return null;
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
