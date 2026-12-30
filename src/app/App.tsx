// 应用外壳（P-01）：标题栏 / 工具栏 / Clusters 树 / 标签栏 / 工作区 / 状态栏 / 弹窗宿 / Toast / 右键菜单
import { useEffect, useRef } from "react";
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
import { SaveMessageDialog } from "../features/topic-data/SaveMessageDialog";
import { GroupsList } from "../features/groups/GroupsList";
import { GroupDetail } from "../features/groups/GroupDetail";
import { ConnectionDialog } from "../features/connections/ConnectionDialog";
import { SendDialog } from "../features/send/SendDialog";
import { SettingsDialog } from "../features/settings/SettingsDialog";
import { Modal } from "./ui";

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

function Toolbar() {
  return (
    <div id="toolbar">
      <div className="toolbar-left">
        <button type="button" className="btn primary" onClick={() => appStore.openDialog({ kind: "connection" })}>
          <Icon name="plus" /> 新建连接
        </button>
        <button type="button" className="btn" title="刷新当前页面与树（F5）" onClick={() => appStore.refreshActive()}>
          <Icon name="refresh" /> 刷新
        </button>
      </div>
      <div className="toolbar-right">
        <button type="button" className="btn" onClick={() => appStore.openDialog({ kind: "settings" })}>
          <Icon name="gear" /> 设置
        </button>
      </div>
    </div>
  );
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
        const startW = parseInt(getComputedStyle(document.documentElement).getPropertyValue("--sidebar-w") || "280", 10) || 280;
        const move = (ev: MouseEvent) => {
          const w = Math.max(210, Math.min(460, startW + ev.clientX - startX));
          document.documentElement.style.setProperty("--sidebar-w", w + "px");
        };
        const up = () => {
          window.removeEventListener("mousemove", move);
          window.removeEventListener("mouseup", up);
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
        {tasks.length ? (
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
        ) : (
          <span className="sb-muted">后台任务：无</span>
        )}
        <span className="sb-chip">本地优先 · 无遥测</span>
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
    case "saveMessage":
      return <SaveMessageDialog key={d.data.datasetId + "|" + d.data.index + "|" + d.data.label} data={d.data} />;
    case "confirm":
      return <ConfirmDialog key={"confirm"} title={d.title} message={d.message} confirmText={d.confirmText} cancelText={d.cancelText} danger={d.danger} />;
    default:
      return null;
  }
}

export default function App() {
  const st = useAppState();

  useEffect(() => {
    void appStore.init();
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "F5") {
        e.preventDefault();
        appStore.refreshActive();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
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
      <div id="app">
        <header id="titlebar">
          <div className="brand">
            <span className="brand-logo" aria-hidden="true">
              K
            </span>
            <span className="brand-name">Kafka Monitor</span>
            <span className="brand-sub">Kafka 开发调试客户端</span>
          </div>
          <div className="titlebar-right">
            {st.info && <span className="titlebar-version">v{st.info.version}</span>}
            <span className="chip chip-proto">本地工具 · 无遥测</span>
          </div>
        </header>
        <Toolbar />
        <div id="main">
          <aside id="sidebar" aria-label="Clusters 树">
            <div className="sidebar-head">
              <span className="sidebar-title">Clusters</span>
              <span className="sidebar-hint">右键节点查看菜单</span>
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
    </>
  );
}
