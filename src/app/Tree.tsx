// P-01 Clusters 树：连接状态、懒加载、左键/双击/右键菜单（对齐 02 §5.2 树节点模型）
import { Fragment } from "react";
import { appStore, useAppState, type TabKind } from "./store";
import { Icon } from "./icons";
import { toKmError } from "../ipc/contract";
import type { ConnectionSummary, TopicSummary } from "../ipc/contract";
import type { MouseEvent as ReactMouseEvent } from "react";
import type { MenuItem } from "./store";

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function toggleKey(key: string): void {
  const exp = appStore.state.expanded;
  if (exp.has(key)) exp.delete(key);
  else exp.add(key);
  appStore.emit();
}

async function lazyLoad(loadedKey: string, loader: () => Promise<unknown>): Promise<void> {
  const st = appStore.state;
  if (st.treeLoaded.has(loadedKey) || st.treeLoading.has(loadedKey)) return;
  st.treeLoading.add(loadedKey);
  appStore.emit();
  try {
    await Promise.all([loader(), sleep(220)]);
    st.treeLoaded.add(loadedKey);
  } catch (e) {
    appStore.toast("加载失败：" + toKmError(e).message, "error");
    st.expanded.delete(loadedKey);
  } finally {
    st.treeLoading.delete(loadedKey);
    appStore.emit();
  }
}

function groupStateClass(state: string): string {
  if (state === "Stable") return "connected";
  if (state === "Empty" || state === "Dead") return "disconnected";
  return "connecting";
}

function LoadingRow() {
  return (
    <div className="tree-loading">
      <Icon name="refresh" className="spin" /> 加载中…
    </div>
  );
}

export function Tree() {
  const st = useAppState();
  const connections = st.connections;

  function openTab(connId: string, kind: TabKind, subject = "", partition: number | null = null, highlight: number | null = null): void {
    appStore.openTab({ connId, kind, subject, partition, highlight });
  }

  function clickFolder(folder: "brokers" | "topics" | "groups", connId: string): void {
    const key = folder + ":" + connId;
    if (appStore.state.expanded.has(key)) {
      appStore.state.expanded.delete(key);
      appStore.emit();
      return;
    }
    appStore.state.expanded.add(key);
    appStore.emit();
    const loader =
      folder === "brokers"
        ? () => appStore.ensureBrokers(connId)
        : folder === "topics"
          ? () => appStore.ensureTopics(connId)
          : () => appStore.ensureGroups(connId);
    void lazyLoad(key, loader);
    if (folder === "topics") openTab(connId, "topics-list");
    if (folder === "groups") openTab(connId, "groups-list");
  }

  function connMenu(e: ReactMouseEvent, c: ConnectionSummary): void {
    e.preventDefault();
    const status = appStore.connStatus(c.id).status;
    const items: (MenuItem | null)[] = [
      status !== "connected" && status !== "connecting" ? { label: "连接", icon: "play", action: () => void appStore.connect(c.id) } : null,
      status === "connected" ? { label: "断开", icon: "stop", action: () => void appStore.disconnect(c.id) } : null,
      status === "connected" ? { label: "刷新", icon: "refresh", action: () => void appStore.refreshConnTree(c.id) } : null,
      { label: "编辑连接…", icon: "edit", action: () => appStore.openDialog({ kind: "connection", connId: c.id }) },
      { label: "删除连接…", icon: "trash", danger: true, action: () => void appStore.confirmDeleteConnection(c.id) },
    ];
    filterMenu(e, items);
  }

  function filterMenu(e: ReactMouseEvent, raw: (MenuItem | null | "-")[]): void {
    const items = raw.filter((x): x is MenuItem => x !== null && x !== undefined) as MenuItem[];
    appStore.showMenu(e.clientX, e.clientY, items);
  }

  function connNode(c: ConnectionSummary) {
    const stt = appStore.connStatus(c.id);
    const exp = st.expanded.has("conn:" + c.id);
    const insecure = appStore.insecureTls(c.id);
    const onRowClick = () => {
      const status = appStore.connStatus(c.id).status;
      if (status === "connected") toggleKey("conn:" + c.id);
      else if (status === "disconnected" || status === "failed") void appStore.connect(c.id);
    };
    return (
      <Fragment key={c.id}>
        <div
          className={"tree-row conn-row" + (exp ? " expanded" : "")}
          role="treeitem"
          aria-expanded={exp}
          title={c.bootstrapServers}
          onClick={(e) => {
            if ((e.target as HTMLElement).closest(".tree-caret")) {
              toggleKey("conn:" + c.id);
              return;
            }
            onRowClick();
          }}
          onDoubleClick={() => {
            if (appStore.isConnected(c.id)) void appStore.disconnect(c.id);
            else if (appStore.connStatus(c.id).status !== "connecting") void appStore.connect(c.id);
          }}
          onContextMenu={(e) => connMenu(e, c)}
        >
          <span className={"tree-caret" + (exp ? " open" : "")}>
            <Icon name="chevron" />
          </span>
          <span
            className={"status-dot " + stt.status}
            title={stt.status === "failed" && stt.error ? stt.error.message : "状态：" + stt.status}
          />
          <span className="tree-label">{c.name}</span>
          {c.securityProtocol !== "PLAINTEXT" && <span className="mini-badge">{c.securityProtocol}</span>}
          {insecure && (
            <span className="warn-badge" title="不安全 TLS：已关闭主机名校验（BR-C05）">
              <Icon name="warning" />
            </span>
          )}
          <span className="tree-actions">
            {stt.status === "disconnected" && (
              <button type="button" className="link-btn" onClick={(e) => { e.stopPropagation(); void appStore.connect(c.id); }}>
                连接
              </button>
            )}
            {stt.status === "failed" && (
              <button type="button" className="link-btn" onClick={(e) => { e.stopPropagation(); void appStore.connect(c.id); }}>
                重试
              </button>
            )}
            {stt.status === "connected" && (
              <button type="button" className="link-btn" onClick={(e) => { e.stopPropagation(); void appStore.disconnect(c.id); }}>
                断开
              </button>
            )}
            <button
              type="button"
              className="icon-btn"
              title="编辑连接"
              onClick={(e) => { e.stopPropagation(); appStore.openDialog({ kind: "connection", connId: c.id }); }}
            >
              <Icon name="edit" />
            </button>
            <button
              type="button"
              className="icon-btn"
              title="删除连接"
              onClick={(e) => { e.stopPropagation(); void appStore.confirmDeleteConnection(c.id); }}
            >
              <Icon name="trash" />
            </button>
          </span>
        </div>
        {exp && (
          <div className="tree-children">
            {stt.status === "connecting" && <div className="tree-note">正在连接…</div>}
            {stt.status === "failed" && (
              <div className="tree-err" title={stt.error?.message}>
                <span className="tree-err-msg">
                  <Icon name="warning" /> {stt.error?.message ?? "连接失败"}
                </span>
                <span className="tree-err-actions">
                  <button type="button" className="link-btn" onClick={() => void appStore.connect(c.id)}>
                    重试
                  </button>
                  <button type="button" className="link-btn" onClick={() => appStore.openDialog({ kind: "connection", connId: c.id })}>
                    编辑连接
                  </button>
                </span>
              </div>
            )}
            {stt.status === "connected" && (
              <>
                {brokersFolder(c)}
                {topicsFolder(c)}
                {groupsFolder(c)}
              </>
            )}
            {stt.status === "disconnected" && <div className="tree-note">点击「连接」以浏览集群资源（默认不自动重连，BR-C10）</div>}
          </div>
        )}
      </Fragment>
    );
  }

  function brokersFolder(c: ConnectionSummary) {
    const key = "brokers:" + c.id;
    const exp = st.expanded.has(key);
    const brokers = st.caches[c.id]?.brokers ?? null;
    const shown = exp && st.treeLoaded.has(key) ? brokers : null;
    return (
      <>
        <div
          className="tree-row node-indent-1"
          role="treeitem"
          aria-expanded={exp}
          onClick={() => clickFolder("brokers", c.id)}
          onDoubleClick={() => openTab(c.id, "brokers-list")}
          onContextMenu={(e) => {
            e.preventDefault();
            filterMenu(e, [
              { label: "打开 Brokers 列表", icon: "list", action: () => openTab(c.id, "brokers-list") },
              { label: "刷新 Brokers", icon: "refresh", action: () => void appStore.ensureBrokers(c.id, true) },
            ]);
          }}
        >
          <span className={"tree-caret" + (exp ? " open" : "")}>
            <Icon name="chevron" />
          </span>
          <Icon name="folder" />
          <span className="tree-label">Brokers{brokers ? " (" + brokers.length + ")" : ""}</span>
        </div>
        {exp && (
          <div className="tree-children">
            {st.treeLoading.has(key) ? (
              <LoadingRow />
            ) : shown ? (
              shown.map((b) => (
                <div
                  key={b.id}
                  className="tree-row leaf node-indent-2"
                  role="treeitem"
                  onClick={() => openTab(c.id, "brokers-list", "", null, b.id)}
                  onContextMenu={(e) => {
                    e.preventDefault();
                    filterMenu(e, [{ label: "打开 Brokers 列表", icon: "list", action: () => openTab(c.id, "brokers-list", "", null, b.id) }]);
                  }}
                >
                  <Icon name="server" />
                  <span className="tree-label">{b.id}</span>
                  <span className="tree-muted">
                    {b.host}:{b.port} · {b.rack == null ? "rack -" : b.rack}
                  </span>
                </div>
              ))
            ) : null}
          </div>
        )}
      </>
    );
  }

  function topicsFolder(c: ConnectionSummary) {
    const key = "topics:" + c.id;
    const exp = st.expanded.has(key);
    const cache = st.caches[c.id];
    const showInternal = st.settings?.showInternalTopics ?? false;
    const visible = cache?.topics ? cache.topics.filter((t) => showInternal || !t.internal) : null;
    const shown = exp && st.treeLoaded.has(key) ? visible : null;
    return (
      <>
        <div
          className="tree-row node-indent-1"
          role="treeitem"
          aria-expanded={exp}
          onClick={() => clickFolder("topics", c.id)}
          onContextMenu={(e) => {
            e.preventDefault();
            filterMenu(e, [
              { label: "打开 Topics 列表", icon: "list", action: () => openTab(c.id, "topics-list") },
              { label: "创建 Topic…", icon: "plus", action: () => appStore.openDialog({ kind: "createTopic", connId: c.id }) },
              { label: "刷新 Topics", icon: "refresh", action: () => void appStore.refreshConnTree(c.id) },
            ]);
          }}
        >
          <span className={"tree-caret" + (exp ? " open" : "")}>
            <Icon name="chevron" />
          </span>
          <Icon name="folder" />
          <span className="tree-label">Topics{visible ? " (" + visible.length + ")" : ""}</span>
        </div>
        {exp && (
          <div className="tree-children">
            {st.treeLoading.has(key) ? <LoadingRow /> : shown ? shown.map((t) => topicNode(c.id, t)) : null}
          </div>
        )}
      </>
    );
  }

  function topicNode(connId: string, t: TopicSummary) {
    const key = "topic:" + connId + ":" + t.name;
    const exp = st.expanded.has(key);
    const partsKey = "parts:" + connId + ":" + t.name;
    const partsLoaded = st.treeLoaded.has(partsKey);
    const parts = st.caches[connId]?.partitions[t.name];
    const partsFolderKey = "partsfolder:" + connId + ":" + t.name;
    const pexp = st.expanded.has(partsFolderKey);
    return (
      <Fragment key={t.name}>
        <div
          className="tree-row leaf node-indent-2"
          role="treeitem"
          aria-expanded={exp}
          title={t.name + " · " + t.partitionCount + " 分区 · " + t.replicationFactor + " 副本"}
          onClick={(e) => {
            if ((e.target as HTMLElement).closest(".tree-caret")) {
              toggleKey(key);
              if (appStore.state.expanded.has(key)) void lazyLoad(partsKey, () => appStore.ensurePartitions(connId, t.name));
            } else {
              openTab(connId, "topic-data", t.name);
            }
          }}
          onContextMenu={(e) => {
            e.preventDefault();
            filterMenu(e, [
              { label: "打开 Data 页", icon: "topic", action: () => openTab(connId, "topic-data", t.name) },
              { label: "发送消息…", icon: "send", action: () => appStore.openDialog({ kind: "send", connId, topic: t.name, partition: null }) },
              { label: "创建 Topic…", icon: "plus", action: () => appStore.openDialog({ kind: "createTopic", connId }) },
              { label: "刷新", icon: "refresh", action: () => void appStore.refreshConnTree(connId) },
            ]);
          }}
        >
          <span className={"tree-caret" + (exp ? " open" : "")}>
            <Icon name="chevron" />
          </span>
          <Icon name="topic" />
          <span className={"tree-label" + (t.internal ? " internal" : "")}>{t.name}</span>
          {t.internal ? <span className="mini-badge">内部</span> : <span className="tree-muted">{t.partitionCount}</span>}
        </div>
        {exp && (
          <div className="tree-children">
            {st.treeLoading.has(partsKey) ? (
              <LoadingRow />
            ) : partsLoaded ? (
              <>
                <div
                  className="tree-row node-indent-3"
                  role="treeitem"
                  aria-expanded={pexp}
                  onClick={() => toggleKey(partsFolderKey)}
                  onContextMenu={(e) => {
                    e.preventDefault();
                    filterMenu(e, [{ label: "刷新分区", icon: "refresh", action: () => void appStore.ensurePartitions(connId, t.name, true) }]);
                  }}
                >
                  <span className={"tree-caret" + (pexp ? " open" : "")}>
                    <Icon name="chevron" />
                  </span>
                  <Icon name="folder" />
                  <span className="tree-label">Partitions{parts ? " (" + parts.length + ")" : ""}</span>
                </div>
                {pexp &&
                  parts &&
                  parts.map((p) => (
                    <div
                      key={p.partition}
                      className="tree-row leaf node-indent-4"
                      role="treeitem"
                      onClick={() => openTab(connId, "partition-data", t.name, p.partition)}
                      onContextMenu={(e) => {
                        e.preventDefault();
                        filterMenu(e, [
                          { label: "打开分区 Data 页", icon: "topic", action: () => openTab(connId, "partition-data", t.name, p.partition) },
                          { label: "发送消息到该分区…", icon: "send", action: () => appStore.openDialog({ kind: "send", connId, topic: t.name, partition: p.partition }) },
                        ]);
                      }}
                    >
                      <Icon name="partition" />
                      <span className="tree-label">Partition {p.partition}</span>
                      <span className="tree-muted">{p.leader == null ? "L:-" : "L:" + p.leader}</span>
                    </div>
                  ))}
                <div
                  className="tree-row leaf node-indent-3"
                  role="treeitem"
                  onClick={() => openTab(connId, "topic-properties", t.name)}
                >
                  <Icon name="file" />
                  <span className="tree-label">Properties</span>
                </div>
              </>
            ) : null}
          </div>
        )}
      </Fragment>
    );
  }

  function groupsFolder(c: ConnectionSummary) {
    const key = "groups:" + c.id;
    const exp = st.expanded.has(key);
    const cache = st.caches[c.id];
    const shown = exp && st.treeLoaded.has(key) ? cache?.groups ?? null : null;
    return (
      <>
        <div
          className="tree-row node-indent-1"
          role="treeitem"
          aria-expanded={exp}
          onClick={() => clickFolder("groups", c.id)}
          onContextMenu={(e) => {
            e.preventDefault();
            filterMenu(e, [
              { label: "打开消费组列表", icon: "list", action: () => openTab(c.id, "groups-list") },
              { label: "刷新消费组", icon: "refresh", action: () => void appStore.refreshConnTree(c.id) },
            ]);
          }}
        >
          <span className={"tree-caret" + (exp ? " open" : "")}>
            <Icon name="chevron" />
          </span>
          <Icon name="users" />
          <span className="tree-label">Consumer Groups{cache?.groups ? " (" + cache.groups.length + ")" : ""}</span>
        </div>
        {exp && (
          <div className="tree-children">
            {st.treeLoading.has(key) ? (
              <LoadingRow />
            ) : shown ? (
              shown.map((g) => (
                <div
                  key={g.groupId}
                  className="tree-row leaf node-indent-2"
                  role="treeitem"
                  title={g.groupId + " · " + g.state}
                  onClick={() => openTab(c.id, "group-detail", g.groupId || "-")}
                  onContextMenu={(e) => {
                    e.preventDefault();
                    filterMenu(e, [
                      { label: "打开详情", icon: "users", action: () => openTab(c.id, "group-detail", g.groupId || "-") },
                      { label: "刷新消费组", icon: "refresh", action: () => void appStore.ensureGroups(c.id, true) },
                    ]);
                  }}
                >
                  <span className={"status-dot " + groupStateClass(g.state)} />
                  <Icon name="users" />
                  <span className="tree-label">{g.groupId || "-"}</span>
                  <span className="tree-muted">{g.state}</span>
                </div>
              ))
            ) : null}
          </div>
        )}
      </>
    );
  }

  return (
    <div id="tree" role="tree" aria-label="连接与资源树">
      {connections.length === 0 ? (
        <div className="tree-empty">
          还没有连接。
          <br />
          <button type="button" className="btn sm primary" onClick={() => appStore.openDialog({ kind: "connection" })}>
            <Icon name="plus" /> 新建连接
          </button>
        </div>
      ) : (
        connections.map((c) => connNode(c))
      )}
    </div>
  );
}
