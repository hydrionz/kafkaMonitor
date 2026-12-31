// 全局应用状态与动作（轻量外部 store + useSyncExternalStore）。组件通过 useAppState() 订阅。
import { useSyncExternalStore } from "react";
import type { ReactNode } from "react";
import { ipc, onAppNotice, onConnectionStatus, onJobProgress } from "../ipc/client";
import { toKmError } from "../ipc/client";
import type {
  AppInfo,
  AppNotice,
  BrokerInfo,
  ClusterInfo,
  ConnectionDetail,
  ConnectionDraft,
  ConnectionStatusEvent,
  ConnectionSummary,
  GroupSummary,
  JobProgressEvent,
  KmError,
  PartitionInfo,
  SecretInput,
  Settings,
  TopicPrefs,
  TopicProperties,
  TopicSummary,
} from "../ipc/client";
import type { IconName } from "./icons";
import { applyTheme } from "./theme";

export type ConnStatus = { status: "disconnected" | "connecting" | "connected" | "failed"; error?: KmError };

export type TabKind =
  | "home"
  | "topics-list"
  | "brokers-list"
  | "groups-list"
  | "topic-data"
  | "partition-data"
  | "topic-properties"
  | "group-detail";

export type TabSpec = { connId: string | null; kind: TabKind; subject?: string; partition?: number | null; highlight?: number | null };

export type Tab = {
  id: string;
  key: string;
  connId: string | null;
  kind: TabKind;
  subject: string;
  partition: number | null;
  highlight: number | null;
  title: string;
  closable: boolean;
};

export type ToastItem = { id: number; kind: "info" | "success" | "error" | "warn"; message: string };

export type MenuItem =
  | { label: string; icon?: IconName; danger?: boolean; disabled?: boolean; action?: () => void }
  | { sep: true };

export type ToastKind = ToastItem["kind"];

export type ExportDialogRequest = {
  datasetId: string;
  topic: string;
  indices: number[];
  payloadBytes: number;
  totalLoaded: number;
  datasetTruncated: boolean;
  dir: string;
  baseName: string;
};

export type DialogState =
  | { kind: "connection"; connId?: string }
  | { kind: "send"; connId: string; topic: string; partition: number | null }
  | { kind: "createTopic"; connId: string }
  | { kind: "settings" }
  | { kind: "shortcuts" }
  | { kind: "export"; data: ExportDialogRequest }
  | {
      kind: "confirm";
      title: string;
      message: ReactNode;
      confirmText: string;
      cancelText?: string;
      danger?: boolean;
      resolve: (ok: boolean) => void;
    }
  | {
      kind: "dangerConfirm";
      title: string;
      message: ReactNode;
      resourceName: string;
      resourceLabel?: string;
      confirmText: string;
      cancelText?: string;
      resolve: (ok: boolean) => void;
    };

export type ConnCache = {
  brokers: BrokerInfo[] | null;
  topics: TopicSummary[] | null;
  groups: GroupSummary[] | null;
  partitions: Record<string, PartitionInfo[]>;
  props: Record<string, TopicProperties>;
  prefs: Record<string, TopicPrefs>;
};

export type AppState = {
  ready: boolean;
  initError: string | null;
  info: AppInfo | null;
  settings: Settings | null;
  connections: ConnectionSummary[];
  connDetails: Record<string, ConnectionDetail>;
  connStatus: Record<string, ConnStatus>;
  connInfo: Record<string, ClusterInfo>;
  caches: Record<string, ConnCache>;
  tabs: Tab[];
  activeTabId: string | null;
  expanded: Set<string>;
  treeLoading: Set<string>;
  treeLoaded: Set<string>;
  toasts: ToastItem[];
  dialog: DialogState | null;
  menu: { x: number; y: number; items: MenuItem[] } | null;
  bgTasks: Map<string, { label: string; cancel: () => void }>;
  jobProgress: Record<string, JobProgressEvent>;
  lastSendProgress: { done: number; total: number; ts: number } | null;
  topicStale: Record<string, number>;
  refreshTick: number;
  sidebarWidth: number;
  detailRatio: number;
  columnWidths: Record<string, Record<string, number>>;
};

const DEFAULT_PREFS: TopicPrefs = { keyContentType: "auto", valueContentType: "auto" };
/** 消息数据页「列表 : 详情」默认比例（详情面板占列表+详情区域的比例）；双击分隔条复位值。 */
export const DEFAULT_DETAIL_RATIO = 0.4;

function keyFor(spec: TabSpec): string {
  return [spec.connId ?? "-", spec.kind, spec.subject ?? "", spec.partition == null ? "" : spec.partition].join(":");
}

class AppStore {
  state: AppState = {
    ready: false,
    initError: null,
    info: null,
    settings: null,
    connections: [],
    connDetails: {},
    connStatus: {},
    connInfo: {},
    caches: {},
    tabs: [],
    activeTabId: null,
    expanded: new Set(),
    treeLoading: new Set(),
    treeLoaded: new Set(),
    toasts: [],
    dialog: null,
    menu: null,
    bgTasks: new Map(),
    jobProgress: {},
    lastSendProgress: null,
    topicStale: {},
    refreshTick: 0,
    sidebarWidth: 280,
    detailRatio: DEFAULT_DETAIL_RATIO,
    columnWidths: {},
  };

  private listeners = new Set<() => void>();
  private version = 0;
  private started = false;
  private toastSeq = 0;
  private tabSeq = 0;
  private columnSaveTimer: number | null = null;

  subscribe = (cb: () => void): (() => void) => {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  };
  getVersion = (): number => this.version;
  emit(): void {
    this.version += 1;
    this.listeners.forEach((cb) => cb());
  }

  // -------------------------------------------------------------------------
  // 启动与事件
  // -------------------------------------------------------------------------
  async init(): Promise<void> {
    if (this.started) return;
    this.started = true;
    try {
      const [settings, info, connections] = await Promise.all([ipc.settingsGet(), ipc.appInfo(), ipc.connectionsList()]);
      this.state.settings = settings;
      this.state.info = info;
      this.state.connections = connections;
      applyTheme(settings.theme);
      await this.loadDetails();
      try {
        const ui = await ipc.uiStateGet();
        const sw = ui?.sidebarWidth;
        if (typeof sw === "number" && Number.isFinite(sw)) this.setSidebarWidthLive(Math.max(210, Math.min(460, sw)));
        const dr = ui?.detailRatio;
        if (typeof dr === "number" && Number.isFinite(dr)) this.state.detailRatio = Math.max(0.2, Math.min(0.8, dr));
        const cw: Record<string, Record<string, number>> = {};
        for (const [pageKey, cols] of Object.entries(ui?.columnWidths ?? {})) {
          if (!cols || typeof cols !== "object") continue;
          const row: Record<string, number> = {};
          for (const [col, w] of Object.entries(cols)) {
            if (typeof w === "number" && Number.isFinite(w)) row[col] = w;
          }
          cw[pageKey] = row;
        }
        this.state.columnWidths = cw;
      } catch {
        /* ui-state 读取失败：使用默认侧栏宽度 */
      }
      for (const c of connections) {
        if (!this.state.connStatus[c.id]) this.state.connStatus[c.id] = { status: "disconnected" };
      }
      const home = this.makeTab({ connId: null, kind: "home", subject: "" });
      this.state.tabs = [home];
      this.state.activeTabId = home.id;
      this.state.ready = true;
      this.emit();
      this.bindEvents();
    } catch (e) {
      this.state.initError = toKmError(e).message;
      this.emit();
    }
  }

  private bindEvents(): void {
    onConnectionStatus((p) => this.onStatusEvent(p)).catch(() => undefined);
    onJobProgress((p) => this.onProgressEvent(p)).catch(() => undefined);
    onAppNotice((p) => this.onNoticeEvent(p)).catch(() => undefined);
  }
  private onStatusEvent(p: ConnectionStatusEvent): void {
    if (p.status === "failed") this.state.connStatus[p.connection_id] = { status: "failed", error: p.error ?? undefined };
    else this.state.connStatus[p.connection_id] = { status: p.status };
    this.emit();
  }
  private onProgressEvent(p: JobProgressEvent): void {
    this.state.jobProgress = { ...this.state.jobProgress, [p.job_id]: p };
    if (p.phase === "send") this.state.lastSendProgress = { done: p.done, total: p.total, ts: Date.now() };
    this.emit();
  }
  private onNoticeEvent(p: AppNotice): void {
    const kind: ToastKind = p.level === "error" ? "error" : p.level === "warn" ? "warn" : "info";
    this.toast(p.hint ? p.message + " — " + p.hint : p.message, kind);
  }

  private async loadDetails(): Promise<void> {
    const entries = await Promise.allSettled(this.state.connections.map((c) => ipc.connectionGet(c.id)));
    entries.forEach((r) => {
      if (r.status === "fulfilled" && r.value) this.state.connDetails[r.value.id] = r.value;
    });
  }

  async refreshConnections(): Promise<void> {
    this.state.connections = await ipc.connectionsList();
    await this.loadDetails();
    for (const c of this.state.connections) {
      if (!this.state.connStatus[c.id]) this.state.connStatus[c.id] = { status: "disconnected" };
    }
    this.emit();
  }

  // -------------------------------------------------------------------------
  // 基础辅助
  // -------------------------------------------------------------------------
  connById(id: string | null | undefined): ConnectionSummary | undefined {
    return this.state.connections.find((c) => c.id === id);
  }
  connName(id: string | null | undefined): string {
    return this.connById(id)?.name ?? String(id ?? "");
  }
  connStatus(id: string): ConnStatus {
    return this.state.connStatus[id] ?? { status: "disconnected" };
  }
  isConnected(id: string): boolean {
    return this.connStatus(id).status === "connected";
  }
  insecureTls(id: string): boolean {
    const d = this.state.connDetails[id];
    return !!d && (d.securityProtocol === "SSL" || d.securityProtocol === "SASL_SSL") && !!d.tls && d.tls.verifyHostname === false;
  }

  toast(message: string, kind: ToastKind = "info"): void {
    const id = ++this.toastSeq;
    this.state.toasts = [...this.state.toasts, { id, kind, message }];
    this.emit();
    window.setTimeout(() => {
      this.state.toasts = this.state.toasts.filter((t) => t.id !== id);
      this.emit();
    }, 4500);
  }

  openDialog(d: DialogState): void {
    this.state.dialog = d;
    this.emit();
  }
  closeDialog(): void {
    const d = this.state.dialog;
    if (!d) return;
    this.state.dialog = null;
    this.emit();
    if (d.kind === "confirm" || d.kind === "dangerConfirm") d.resolve(false);
  }
  resolveConfirm(ok: boolean): void {
    const d = this.state.dialog;
    if (!d || d.kind !== "confirm") return;
    this.state.dialog = null;
    this.emit();
    d.resolve(ok);
  }
  resolveDangerConfirm(ok: boolean): void {
    const d = this.state.dialog;
    if (!d || d.kind !== "dangerConfirm") return;
    this.state.dialog = null;
    this.emit();
    d.resolve(ok);
  }
  // 通用破坏性操作确认（OPT-08）：调用方传入资源名，用户须输入匹配后才可确认；取消/关闭返回 false
  confirmDestructive(opts: {
    title: string;
    message: ReactNode;
    resourceName: string;
    resourceLabel?: string;
    confirmText?: string;
    cancelText?: string;
  }): Promise<boolean> {
    return new Promise((resolve) => {
      this.openDialog({
        kind: "dangerConfirm",
        title: opts.title,
        message: opts.message,
        resourceName: opts.resourceName,
        resourceLabel: opts.resourceLabel,
        confirmText: opts.confirmText ?? "确认执行",
        cancelText: opts.cancelText,
        resolve,
      });
    });
  }
  confirm(opts: { title: string; message: ReactNode; confirmText?: string; cancelText?: string; danger?: boolean }): Promise<boolean> {
    return new Promise((resolve) => {
      this.openDialog({
        kind: "confirm",
        title: opts.title,
        message: opts.message,
        confirmText: opts.confirmText ?? "确定",
        cancelText: opts.cancelText,
        danger: opts.danger,
        resolve,
      });
    });
  }

  showMenu(x: number, y: number, items: MenuItem[]): void {
    this.state.menu = { x, y, items };
    this.emit();
  }
  hideMenu(): void {
    if (this.state.menu) {
      this.state.menu = null;
      this.emit();
    }
  }

  registerTask(jobId: string, label: string, cancel: () => void): void {
    this.state.bgTasks = new Map(this.state.bgTasks);
    this.state.bgTasks.set(jobId, { label, cancel });
    this.emit();
  }
  unregisterTask(jobId: string): void {
    if (!this.state.bgTasks.has(jobId)) return;
    const next = new Map(this.state.bgTasks);
    next.delete(jobId);
    this.state.bgTasks = next;
    this.emit();
  }

  markTopicStale(connId: string, topic: string): void {
    const k = connId + "|" + topic;
    this.state.topicStale = { ...this.state.topicStale, [k]: (this.state.topicStale[k] ?? 0) + 1 };
    this.emit();
  }
  topicStaleVersion(connId: string, topic: string): number {
    return this.state.topicStale[connId + "|" + topic] ?? 0;
  }

  refreshActive(): void {
    this.state.refreshTick += 1;
    this.emit();
  }

  setSidebarWidthLive(w: number): void {
    this.state.sidebarWidth = w;
    document.documentElement.style.setProperty("--sidebar-w", w + "px");
  }

  async saveUiState(): Promise<void> {
    try {
      await ipc.uiStateSave({
        window: { width: window.innerWidth, height: window.innerHeight, x: null, y: null, maximized: false },
        sidebarWidth: this.state.sidebarWidth,
        detailRatio: this.state.detailRatio,
        columnWidths: this.state.columnWidths,
      });
    } catch {
      /* ui-state 写入失败不影响使用（非关键路径） */
    }
  }

  // 列宽变更：防抖 350ms 后落盘 ui_state.columnWidths（按页面键区分，不同 Topic/分区互不串扰）
  setColumnWidths(pageKey: string, widths: Record<string, number>): void {
    this.state.columnWidths = { ...this.state.columnWidths, [pageKey]: { ...widths } };
    this.emit();
    if (this.columnSaveTimer != null) window.clearTimeout(this.columnSaveTimer);
    this.columnSaveTimer = window.setTimeout(() => {
      this.columnSaveTimer = null;
      void this.saveUiState();
    }, 350);
  }

  setDetailRatio(ratio: number): void {
    this.state.detailRatio = Math.max(0.2, Math.min(0.8, Math.round(ratio * 1000) / 1000));
    this.emit();
    void this.saveUiState();
  }

  // -------------------------------------------------------------------------
  // 标签页
  // -------------------------------------------------------------------------
  private titleFor(tab: Omit<Tab, "title">): string {
    const cn = tab.connId ? this.connName(tab.connId) : "";
    switch (tab.kind) {
      case "home":
        return "开始";
      case "topics-list":
        return "Topics · " + cn;
      case "brokers-list":
        return "Brokers · " + cn;
      case "groups-list":
        return "Consumer Groups · " + cn;
      case "topic-data":
        return tab.subject + " · Data";
      case "partition-data":
        return tab.subject + " / " + tab.partition + " · Data";
      case "topic-properties":
        return tab.subject + " · Properties";
      case "group-detail":
        return tab.subject;
      default:
        return "页面";
    }
  }
  private makeTab(spec: TabSpec): Tab {
    const base: Omit<Tab, "title"> = {
      id: "t" + (++this.tabSeq),
      key: keyFor(spec),
      connId: spec.connId ?? null,
      kind: spec.kind,
      subject: spec.subject ?? "",
      partition: spec.partition == null ? null : spec.partition,
      highlight: spec.highlight == null ? null : spec.highlight,
      closable: spec.kind !== "home",
    };
    return { ...base, title: this.titleFor(base) };
  }
  openTab(spec: TabSpec): Tab {
    const key = keyFor(spec);
    let tab = this.state.tabs.find((t) => t.key === key);
    if (!tab) {
      tab = this.makeTab(spec);
      this.state.tabs = [...this.state.tabs, tab];
      this.state.activeTabId = tab.id;
      this.emit();
    } else {
      if (spec.highlight != null && tab.highlight !== spec.highlight) {
        tab.highlight = spec.highlight;
        this.emit();
      }
      if (this.state.activeTabId !== tab.id) {
        this.state.activeTabId = tab.id;
        this.emit();
      }
    }
    return tab;
  }
  closeTab(id: string): void {
    const idx = this.state.tabs.findIndex((t) => t.id === id);
    if (idx < 0) return;
    const next = this.state.tabs.filter((t) => t.id !== id);
    this.state.tabs = next;
    if (this.state.activeTabId === id) {
      const fallback = next[Math.min(idx, next.length - 1)] ?? null;
      this.state.activeTabId = fallback ? fallback.id : null;
    }
    this.emit();
  }
  activateTab(id: string): void {
    if (this.state.activeTabId !== id) {
      this.state.activeTabId = id;
      this.emit();
    }
  }
  openHome(): void {
    const existing = this.state.tabs.find((t) => t.kind === "home");
    if (existing) this.activateTab(existing.id);
    else this.openTab({ connId: null, kind: "home", subject: "" });
  }

  // -------------------------------------------------------------------------
  // 连接
  // -------------------------------------------------------------------------
  private cacheOf(connId: string): ConnCache {
    let c = this.state.caches[connId];
    if (!c) {
      c = { brokers: null, topics: null, groups: null, partitions: {}, props: {}, prefs: {} };
      this.state.caches = { ...this.state.caches, [connId]: c };
    }
    return c;
  }

  async ensureBrokers(connId: string, force = false): Promise<BrokerInfo[]> {
    const c = this.cacheOf(connId);
    if (c.brokers && !force) return c.brokers;
    const r = await ipc.clusterBrokers(connId);
    c.brokers = r;
    this.emit();
    return r;
  }
  async ensureTopics(connId: string, force = false): Promise<TopicSummary[]> {
    const c = this.cacheOf(connId);
    if (c.topics && !force) return c.topics;
    const r = await ipc.topicsList(connId);
    c.topics = r;
    this.emit();
    return r;
  }
  async ensureGroups(connId: string, force = false): Promise<GroupSummary[]> {
    const c = this.cacheOf(connId);
    if (c.groups && !force) return c.groups;
    const r = await ipc.groupsList(connId);
    c.groups = r;
    this.emit();
    return r;
  }
  async ensurePartitions(connId: string, topic: string, force = false): Promise<PartitionInfo[]> {
    const c = this.cacheOf(connId);
    if (c.partitions[topic] && !force) return c.partitions[topic];
    const r = await ipc.topicPartitions(connId, topic);
    c.partitions[topic] = r;
    this.emit();
    return r;
  }
  async ensureProps(connId: string, topic: string, force = false): Promise<TopicProperties> {
    const c = this.cacheOf(connId);
    if (c.props[topic] && !force) return c.props[topic];
    const r = await ipc.topicProperties(connId, topic);
    c.props[topic] = r;
    this.emit();
    return r;
  }
  async ensurePrefs(connId: string, topic: string, force = false): Promise<TopicPrefs> {
    const c = this.cacheOf(connId);
    if (c.prefs[topic] && !force) return c.prefs[topic];
    const r = await ipc.topicPrefsGet(connId, topic);
    c.prefs[topic] = r;
    this.emit();
    return r;
  }
  prefsOf(connId: string, topic: string): TopicPrefs {
    return this.state.caches[connId]?.prefs[topic] ?? DEFAULT_PREFS;
  }
  setPrefs(connId: string, topic: string, prefs: TopicPrefs): void {
    const c = this.cacheOf(connId);
    c.prefs[topic] = prefs;
    this.emit();
  }

  async connect(connId: string, opts?: { silent?: boolean }): Promise<void> {
    const cur = this.connStatus(connId).status;
    if (cur === "connecting" || cur === "connected") return;
    this.state.connStatus = { ...this.state.connStatus, [connId]: { status: "connecting" } };
    this.emit();
    try {
      const info = await ipc.clusterConnect(connId);
      this.state.connInfo = { ...this.state.connInfo, [connId]: info };
      this.cacheOf(connId);
      this.state.connStatus = { ...this.state.connStatus, [connId]: { status: "connected" } };
      if (!opts?.silent) this.toast("已连接「" + this.connName(connId) + "」：" + info.brokerCount + " 个 Broker", "success");
      this.emit();
      await Promise.allSettled([this.ensureBrokers(connId), this.ensureTopics(connId), this.ensureGroups(connId)]);
      this.emit();
    } catch (e) {
      const err = toKmError(e);
      this.state.connStatus = { ...this.state.connStatus, [connId]: { status: "failed", error: err } };
      this.emit();
      if (!opts?.silent) this.toast("连接失败：" + err.message, "error");
    }
  }

  async disconnect(connId: string): Promise<void> {
    if (!this.isConnected(connId)) return;
    try {
      await ipc.clusterDisconnect(connId);
    } catch {
      /* 断开失败仍按本地断开处理，事件会以 connection://status 为准 */
    }
    this.state.connStatus = { ...this.state.connStatus, [connId]: { status: "disconnected" } };
    this.emit();
    this.toast("已断开「" + this.connName(connId) + "」（连接配置保留）");
  }

  async refreshConnTree(connId: string): Promise<void> {
    try {
      await Promise.all([this.ensureBrokers(connId, true), this.ensureTopics(connId, true), this.ensureGroups(connId, true)]);
      this.state.treeLoaded.add("brokers:" + connId);
      this.state.treeLoaded.add("topics:" + connId);
      this.state.treeLoaded.add("groups:" + connId);
      this.emit();
      this.toast("已刷新「" + this.connName(connId) + "」的 Brokers / Topics / Consumer Groups");
    } catch (e) {
      this.toast("刷新失败：" + toKmError(e).message, "error");
    }
  }

  async saveConnection(draft: ConnectionDraft, secrets?: SecretInput): Promise<ConnectionSummary> {
    const sum = await ipc.connectionSave(draft, secrets);
    this.state.connections = await ipc.connectionsList();
    try {
      this.state.connDetails[sum.id] = await ipc.connectionGet(sum.id);
    } catch {
      /* detail 读取失败不阻塞保存结果 */
    }
    if (!this.state.connStatus[sum.id]) this.state.connStatus[sum.id] = { status: "disconnected" };
    this.emit();
    return sum;
  }

  async deleteConnection(connId: string): Promise<void> {
    const name = this.connName(connId);
    try {
      if (this.isConnected(connId)) {
        try {
          await ipc.clusterDisconnect(connId);
        } catch {
          /* ignore */
        }
      }
      await ipc.connectionDelete(connId);
      this.state.tabs.filter((t) => t.connId === connId).forEach((t) => this.closeTab(t.id));
      delete this.state.connStatus[connId];
      delete this.state.connDetails[connId];
      delete this.state.connInfo[connId];
      delete this.state.caches[connId];
      await this.refreshConnections();
      this.toast("连接「" + name + "」已删除", "success");
    } catch (e) {
      this.toast("删除失败：" + toKmError(e).message, "error");
    }
  }

  async confirmDeleteConnection(connId: string): Promise<void> {
    const name = this.connName(connId);
    const ok = await this.confirm({
      title: "删除连接",
      message: (
        <>
          删除连接「<b>{name}</b>」？<br />
          <br />
          将同时删除本地配置、操作系统凭据库中的凭据与 Topic 偏好，<b>不影响集群</b>。已连接的将先断开。
        </>
      ),
      confirmText: "删除连接",
      danger: true,
    });
    if (ok) await this.deleteConnection(connId);
  }

  async updateSettings(patch: Partial<Settings>): Promise<Settings> {
    const res = await ipc.settingsUpdate(patch);
    this.state.settings = res;
    applyTheme(res.theme);
    this.emit();
    return res;
  }
}

export const appStore = new AppStore();

export function useAppState(): AppState {
  useSyncExternalStore(appStore.subscribe, appStore.getVersion, appStore.getVersion);
  return appStore.state;
}

export { DEFAULT_PREFS };
