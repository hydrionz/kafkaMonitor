// 应用外壳（P-01）：无边框自定义顶栏（交通灯 + 拖拽区）/ Clusters 树 / 标签栏 / 工作区 / 状态栏 / 弹窗宿 / Toast / 右键菜单
import { useEffect, useRef, useState } from "react";
import type { CSSProperties, ReactNode } from "react";
import { appStore, useAppState, type Tab } from "./store";
import { Icon } from "./icons";
import { Tree } from "./Tree";
import { HomePage } from "../features/home/HomePage";
import { TopicsList } from "../features/browser/TopicsList";
import { BrokersList } from "../features/browser/BrokersList";
import { TopicProperties } from "../features/browser/TopicProperties";
import { CreateTopicDialog } from "../features/browser/CreateTopicDialog";
import { DataView } from "../features/topic-data/DataView";
import { ExportDialog } from "../features/topic-data/ExportDialog";
import { GroupsList } from "../features/groups/GroupsList";
import { GroupDetail } from "../features/groups/GroupDetail";
import { ConnectionDialog } from "../features/connections/ConnectionDialog";
import { SendDialog } from "../features/send/SendDialog";
import { SettingsDialog } from "../features/settings/SettingsDialog";
import { Modal } from "./ui";
import { useNativeFileDrop } from "./fileDrop";
import { ShortcutsDialog } from "./ShortcutsDialog";
import { applyTheme } from "./theme";
import { IS_MAC, ResizeHandles, TopBar, useWindowState } from "./WindowChrome";

function TabContent({ tab, active }: { tab: Tab; active: boolean }) {
  switch (tab.kind) {
    case "home":
      return <HomePage />;
    case "topics-list":
      return <TopicsList tab={tab} active={active} />;
    case "brokers-list":
      return <BrokersList tab={tab} active={active} />;
    case "topic-properties":
      return <TopicProperties tab={tab} active={active} />;
    case "topic-data":
    case "partition-data":
      return <DataView tab={tab} active={active} />;
    case "groups-list":
      return <GroupsList tab={tab} active={active} />;
    case "group-detail":
      return <GroupDetail tab={tab} active={active} />;
    default:
      return null;
  }
}

function TabBar() {
  const st = useAppState();
  return (
    <div id="tabbar" role="tablist" aria-label="工作区标签页">
      {st.tabs.map((t) => (
        <div
          key={t.id}
          className={"tab" + (t.id === st.activeTabId ? " active" : "")}
          role="tab"
          aria-selected={t.id === st.activeTabId}
          title={t.title}
          onClick={() => appStore.activateTab(t.id)}
        >
          <span className="tab-title">{t.title}</span>
          {t.closable && (
            <button
              type="button"
              className="tab-x"
              aria-label={"关闭标签 " + t.title}
              onClick={(e) => {
                e.stopPropagation();
                appStore.closeTab(t.id);
              }}
            >
              <Icon name="x" />
            </button>
          )}
        </div>
      ))}
      <div className="tabbar-fill" />
    </div>
  );
}

function EmptyWorkspace() {
  return (
    <div className="ws-empty">
      <div className="ws-empty-ico">
        <Icon name="topic" size={22} />
      </div>
      <h2>尚未打开任何页面</h2>
      <p>新建连接或从左侧 Clusters 树打开 Topic / 消费组页面；也可以回到开始页。</p>
      <div className="ws-empty-actions">
        <button type="button" className="btn primary" onClick={() => appStore.openDialog({ kind: "connection" })}>
          <Icon name="plus" /> 新建连接
        </button>
        <button type="button" className="btn" onClick={() => appStore.openHome()}>
          <Icon name="home" /> 打开开始页
        </button>
      </div>
    </div>
  );
}

function Workspace() {
  const st = useAppState();
  if (!st.tabs.length) return <EmptyWorkspace />;
  return (
    <>
      {st.tabs.map((t) => (
        <div key={t.id} className="tab-panel" style={{ display: t.id === st.activeTabId ? "block" : "none" }}>
          <TabContent tab={t} active={t.id === st.activeTabId} />
        </div>
      ))}
    </>
  );
}

function SidebarResizer() {
  return (
    <div
      id="sidebar-resizer"
      title="拖动调整宽度"
      onMouseDown={(e) => {
        e.preventDefault();
        const startX = e.clientX;
        const startW = appStore.state.sidebarWidth;
        const move = (ev: MouseEvent) => {
          appStore.setSidebarWidthLive(Math.max(210, Math.min(460, startW + ev.clientX - startX)));
        };
        const up = () => {
          window.removeEventListener("mousemove", move);
          window.removeEventListener("mouseup", up);
          void appStore.saveUiState();
        };
        window.addEventListener("mousemove", move);
        window.addEventListener("mouseup", up);
      }}
    />
  );
}

function StatusBar() {
  const st = useAppState();
  const tab = st.tabs.find((t) => t.id === st.activeTabId) ?? null;
  const connId = tab?.connId ?? null;
  let left: ReactNode;
  if (connId) {
    const status = appStore.connStatus(connId).status;
    const name = appStore.connName(connId);
    if (status === "disconnected") {
      left = (
        <>
          <span className="sb-dot disconnected" />
          <span className="sb-text">{name} · 已断开</span>
        </>
      );
    } else if (status === "connecting") {
      left = (
        <>
          <span className="sb-dot connecting" />
          <span className="sb-text">{name} · 连接中…</span>
        </>
      );
    } else if (status === "failed") {
      const err = appStore.connStatus(connId).error;
      left = (
        <>
          <span className="sb-dot failed" />
          <span className="sb-text">
            {name} · 连接失败：{err?.message ?? ""}
          </span>
        </>
      );
    } else {
      const cache = st.caches[connId];
      const b = cache?.brokers?.length ?? st.connInfo[connId]?.brokerCount ?? "-";
      const showInternal = st.settings?.showInternalTopics ?? false;
      const tCount = cache?.topics ? cache.topics.filter((x) => !x.internal || showInternal).length : "-";
      const gCount = cache?.groups ? cache.groups.length : "-";
      left = (
        <>
          <span className="sb-dot connected" />
          <span className="sb-text">
            {name} · {b} Brokers · {tCount} Topics · {gCount} Consumer Groups
          </span>
        </>
      );
    }
  } else {
    const connected = st.connections.filter((c) => appStore.isConnected(c.id));
    left = connected.length ? (
      <>
        <span className="sb-dot connected" />
        <span className="sb-text">已连接 {connected.length} 个集群：{connected.map((c) => c.name).join("、")}</span>
      </>
    ) : (
      <>
        <span className="sb-dot disconnected" />
        <span className="sb-text">未连接任何集群</span>
      </>
    );
  }
  const tasks = Array.from(st.bgTasks.entries());
  return (
    <footer id="statusbar">
      <div className="sb-left">{left}</div>
      <div className="sb-right">
        {tasks.length > 0 && (
          <span className="sb-tasks">
            后台任务：
            {tasks.map(([jobId, t]) => (
              <span key={jobId} className="sb-task">
                <Icon name="refresh" className="spin" />
                {t.label}{" "}
                <button type="button" className="link-btn" onClick={() => t.cancel()}>
                  取消
                </button>
              </span>
            ))}
          </span>
        )}
      </div>
    </footer>
  );
}

function ToastHost() {
  const st = useAppState();
  return (
    <div id="toasts" aria-live="polite">
      {st.toasts.map((t) => (
        <div key={t.id} className={"toast " + t.kind} role="status">
          <Icon name={t.kind === "success" ? "check" : t.kind === "error" || t.kind === "warn" ? "warning" : "info"} />
          <span className="toast-msg">{t.message}</span>
        </div>
      ))}
    </div>
  );
}

function ContextMenu() {
  const st = useAppState();
  const menu = st.menu;
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!menu) return;
    const onDown = (e: MouseEvent) => {
      if (ref.current && !ref.current.contains(e.target as Node)) appStore.hideMenu();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") appStore.hideMenu();
    };
    const onBlur = () => appStore.hideMenu();
    window.addEventListener("mousedown", onDown, true);
    window.addEventListener("keydown", onKey);
    window.addEventListener("blur", onBlur);
    return () => {
      window.removeEventListener("mousedown", onDown, true);
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("blur", onBlur);
    };
  }, [menu]);
  if (!menu) return null;
  const estH = Math.min(window.innerHeight - 16, menu.items.length * 32 + 16);
  const style: CSSProperties = { left: Math.min(menu.x, window.innerWidth - 200), top: Math.min(menu.y, window.innerHeight - estH) };
  return (
    <div id="ctx-menu" className="ctx-menu" ref={ref} style={style}>
      {menu.items.map((it, i) =>
        "sep" in it ? (
          <div key={i} className="ctx-sep" />
        ) : (
          <button
            key={i}
            type="button"
            className={"ctx-item" + (it.danger ? " danger" : "")}
            disabled={it.disabled}
            onClick={() => {
              appStore.hideMenu();
              it.action?.();
            }}
          >
            <Icon name={it.icon ?? "chevron"} />
            <span>{it.label}</span>
          </button>
        ),
      )}
    </div>
  );
}

function ConfirmDialog(props: { title: string; message: ReactNode; confirmText: string; cancelText?: string; danger?: boolean }) {
  return (
    <Modal
      title={props.title}
      width={460}
      onClose={() => appStore.resolveConfirm(false)}
      footer={
        <>
          <button type="button" className="btn" onClick={() => appStore.resolveConfirm(false)}>
            {props.cancelText ?? "取消"}
          </button>
          <button type="button" className={"btn " + (props.danger ? "danger solid" : "primary")} onClick={() => appStore.resolveConfirm(true)}>
            {props.confirmText}
          </button>
        </>
      }
    >
      <div className="confirm-body">{props.message}</div>
    </Modal>
  );
}

// OPT-08 通用破坏性操作确认（EXT-02/04 复用）：必须输入资源名精确匹配（trim 后）才可确认
function DangerConfirmDialog(props: {
  title: string;
  message: ReactNode;
  resourceName: string;
  resourceLabel?: string;
  confirmText: string;
  cancelText?: string;
}) {
  const [text, setText] = useState("");
  const matched = text.trim() === props.resourceName;
  const label = props.resourceLabel ?? "资源名";
  const cancel = () => appStore.resolveDangerConfirm(false);
  const confirm = () => {
    if (matched) appStore.resolveDangerConfirm(true);
  };
  return (
    <Modal
      title={props.title}
      width={520}
      onClose={cancel}
      footer={
        <>
          <button type="button" className="btn" onClick={cancel}>
            {props.cancelText ?? "取消"}
          </button>
          <button
            type="button"
            className="btn danger solid"
            disabled={!matched}
            title={matched ? undefined : "请输入完整的" + label + "以启用确认"}
            onClick={confirm}
          >
            {props.confirmText}
          </button>
        </>
      }
    >
      <div className="form danger-confirm">
        <div className="banner error">
          <Icon name="warning" />
          <div className="banner-main">{props.message}</div>
        </div>
        <div className="field">
          <span className="field-label">
            此操作不可撤销。请输入{label} <code className="danger-name">{props.resourceName}</code> 以确认：
          </span>
          <input
            className={"input mono" + (text && !matched ? " invalid" : "")}
            value={text}
            autoComplete="off"
            spellCheck={false}
            placeholder={"输入 " + props.resourceName}
            aria-label={"输入" + label + "以确认"}
            onChange={(e) => setText(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                confirm();
              }
            }}
          />
          {text && !matched && <span className="err">与{label}不一致（需完全匹配，首尾空白忽略）</span>}
        </div>
      </div>
    </Modal>
  );
}

function ModalHost() {
  const st = useAppState();
  const d = st.dialog;
  if (!d) return null;
  switch (d.kind) {
    case "connection":
      return <ConnectionDialog connId={d.connId} />;
    case "send":
      return <SendDialog key={d.connId + "|" + d.topic + "|" + d.partition} connId={d.connId} topic={d.topic} partition={d.partition} />;
    case "createTopic":
      return <CreateTopicDialog key={d.connId} connId={d.connId} />;
    case "settings":
      return <SettingsDialog key={"settings"} />;
    case "shortcuts":
      return <ShortcutsDialog key={"shortcuts"} />;
    case "export":
      return <ExportDialog key={d.data.datasetId + "|" + d.data.baseName} data={d.data} />;
    case "confirm":
      return <ConfirmDialog key={"confirm"} title={d.title} message={d.message} confirmText={d.confirmText} cancelText={d.cancelText} danger={d.danger} />;
    case "dangerConfirm":
      return (
        <DangerConfirmDialog
          key={"dangerConfirm"}
          title={d.title}
          message={d.message}
          resourceName={d.resourceName}
          resourceLabel={d.resourceLabel}
          confirmText={d.confirmText}
          cancelText={d.cancelText}
        />
      );
    default:
      return null;
  }
}

export default function App() {
  const st = useAppState();
  const { maximized } = useWindowState();
  useNativeFileDrop();

  useEffect(() => {
    void appStore.init();
  }, []);

  // 全局快捷键（OPT-07）：输入框聚焦时不触发；清单见 F1 / 顶栏键盘按钮
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const dialogOpen = !!appStore.state.dialog;
      if (e.key === "F1") {
        e.preventDefault();
        if (!dialogOpen) appStore.openDialog({ kind: "shortcuts" });
        return;
      }
      if (e.key === "F5") {
        e.preventDefault();
        appStore.refreshActive();
        return;
      }
      const mod = IS_MAC ? e.metaKey : e.ctrlKey;
      if (!mod || e.altKey) return;
      if (dialogOpen) return; // 对话框内组合键交给对话框自身（Esc 关闭，SendDialog 的 Ctrl+Enter 发送）
      const target = e.target instanceof HTMLElement ? e.target : null;
      const editable =
        !!target &&
        (target.tagName === "INPUT" || target.tagName === "TEXTAREA" || target.tagName === "SELECT" || target.isContentEditable);
      const key = e.key.toLowerCase();
      if (key === "tab") {
        if (editable) return;
        const tabs = appStore.state.tabs;
        if (tabs.length < 2) return;
        e.preventDefault();
        const idx = tabs.findIndex((t) => t.id === appStore.state.activeTabId);
        const next = tabs[(idx + (e.shiftKey ? -1 : 1) + tabs.length) % tabs.length];
        if (next) appStore.activateTab(next.id);
        return;
      }
      if (editable || e.shiftKey) return;
      if (key === "f") {
        e.preventDefault();
        const el = Array.from(document.querySelectorAll<HTMLInputElement>("input[data-focus-filter]")).find(
          (x) => x.getClientRects().length > 0,
        );
        if (el) {
          el.focus();
          el.select();
        }
        return;
      }
      if (key === "n") {
        e.preventDefault();
        appStore.openDialog({ kind: "connection" });
        return;
      }
      if (key === "w") {
        e.preventDefault();
        const tab = appStore.state.tabs.find((t) => t.id === appStore.state.activeTabId);
        if (tab?.closable) appStore.closeTab(tab.id);
        return;
      }
      if (key === ",") {
        e.preventDefault();
        appStore.openDialog({ kind: "settings" });
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  // 主题：system 时跟随系统浅色/深色实时切换
  useEffect(() => {
    const mq = window.matchMedia?.("(prefers-color-scheme: dark)");
    if (!mq) return;
    const onChange = () => applyTheme(appStore.state.settings?.theme);
    mq.addEventListener("change", onChange);
    return () => mq.removeEventListener("change", onChange);
  }, []);

  // 禁止浏览器默认右键菜单（树节点等自定义右键菜单由各自的 onContextMenu 处理；输入框仍可正常编辑/选择/快捷键复制粘贴）
  useEffect(() => {
    const onCtx = (e: MouseEvent) => e.preventDefault();
    document.addEventListener("contextmenu", onCtx);
    return () => document.removeEventListener("contextmenu", onCtx);
  }, []);

  if (!st.ready) {
    if (st.initError) {
      return (
        <div className="boot-screen">
          <h1>Kafka Monitor</h1>
          <p>初始化失败：{st.initError}</p>
          <button type="button" className="btn primary" onClick={() => window.location.reload()}>
            重新加载
          </button>
        </div>
      );
    }
    return (
      <div className="boot-screen">
        <Icon name="refresh" className="spin" size={22} />
        <h1>Kafka Monitor</h1>
        <p>正在加载配置与连接…</p>
      </div>
    );
  }

  return (
    <>
      <div id="app" data-maximized={maximized ? "true" : undefined}>
        <TopBar />
        <div id="main">
          <aside id="sidebar" aria-label="Clusters 树">
            <div className="sidebar-head">
              <span className="sidebar-title">Clusters</span>
              <button
                type="button"
                className="btn sm primary sidebar-new"
                title="新建连接"
                onClick={() => appStore.openDialog({ kind: "connection" })}
              >
                <Icon name="plus" /> 新建连接
              </button>
            </div>
            <Tree />
            <SidebarResizer />
          </aside>
          <section id="workspace-wrap">
            <TabBar />
            <main id="workspace" aria-live="polite">
              <Workspace />
            </main>
          </section>
        </div>
        <StatusBar />
      </div>
      <ToastHost />
      <div id="modal-root" />
      <ModalHost />
      <ContextMenu />
      <ResizeHandles />
    </>
  );
}
