// P-03 Topics 列表页：搜索（100ms 防抖）/ 显示内部 Topic（与设置双向同步）/ 创建 Topic / 刷新
import { useCallback, useEffect, useMemo, useState } from "react";
import { appStore, useAppState } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { EmptyState, SkeletonTable } from "../../app/ui";
import { toKmError } from "../../ipc/client";

export function TopicsList({ tab, active }: ViewProps) {
  const st = useAppState();
  const connId = tab.connId as string;
  const [search, setSearch] = useState("");
  const [debounced, setDebounced] = useState("");
  const [loading, setLoading] = useState(true);
  const [selectedName, setSelectedName] = useState<string | null>(null);

  const conn = st.connections.find((c) => c.id === connId);
  const cache = st.caches[connId];
  const all = cache?.topics ?? null;
  const showInternal = st.settings?.showInternalTopics ?? false;

  const load = useCallback(
    async (force: boolean) => {
      setLoading(true);
      try {
        await appStore.ensureTopics(connId, force);
      } catch (e) {
        appStore.toast("加载 Topics 失败：" + toKmError(e).message, "error");
      }
      setLoading(false);
    },
    [connId],
  );

  useEffect(() => {
    void load(false);
  }, [load]);
  useRefresh(active, () => void load(true));

  useEffect(() => {
    const t = window.setTimeout(() => setDebounced(search), 100);
    return () => window.clearTimeout(t);
  }, [search]);

  const visibleAll = useMemo(() => (all ?? []).filter((t) => showInternal || !t.internal), [all, showInternal]);
  const rows = useMemo(() => {
    const q = debounced.trim().toLowerCase();
    return visibleAll.filter((t) => !q || t.name.toLowerCase().includes(q));
  }, [visibleAll, debounced]);

  const onToggleInternal = async (checked: boolean) => {
    try {
      await appStore.updateSettings({ showInternalTopics: checked });
    } catch (e) {
      appStore.toast("更新设置失败：" + toKmError(e).message, "error");
    }
  };

  return (
    <div className="view page">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name="topic" /> Topics
          </h1>
          <div className="view-sub">
            连接 {conn?.name ?? connId}
            {conn ? "（" + conn.bootstrapServers + "）" : ""}
            {conn && conn.securityProtocol !== "PLAINTEXT" ? " · " + conn.securityProtocol : ""}
          </div>
        </div>
        <div className="view-actions">
          <button type="button" className="btn primary" onClick={() => appStore.openDialog({ kind: "createTopic", connId })}>
            <Icon name="plus" /> 创建 Topic
          </button>
          <button type="button" className="btn" onClick={() => void load(true)}>
            <Icon name="refresh" className={loading ? "spin" : undefined} /> 刷新
          </button>
        </div>
      </div>

      <div className="card">
        <div className="list-toolbar">
          <span className="search-box">
            <Icon name="search" />
            <input
              className="input"
              type="text"
              placeholder="搜索 Topic…（忽略大小写子串）"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              aria-label="搜索 Topic"
              data-focus-filter
            />
          </span>
          <label className="chk">
            <input type="checkbox" checked={showInternal} onChange={(e) => void onToggleInternal(e.target.checked)} /> 显示内部 Topic
          </label>
          <span className="muted">内部 Topic 默认隐藏</span>
          <span className="dv-spacer" />
          <span className="dv-count">{all ? "显示 " + rows.length + " / " + visibleAll.length + " 个（含内部共 " + all.length + " 个）" : ""}</span>
        </div>
        <div className="table-wrap">
          {loading || !all ? (
            <SkeletonTable cols={4} />
          ) : visibleAll.length === 0 ? (
            <EmptyState
              icon="topic"
              title="该集群还没有 Topic"
              desc="点击右上角「创建 Topic」新建第一个 Topic；内部 Topic 可通过「显示内部 Topic」开关查看。"
            />
          ) : rows.length === 0 ? (
            <EmptyState
              icon="search"
              title="没有匹配的 Topic"
              desc={"没有名称包含「" + debounced + "」的 Topic（当前显示 " + visibleAll.length + " 个）。"}
            />
          ) : (
            <table className="table clickable-rows">
              <thead>
                <tr>
                  <th>名称</th>
                  <th style={{ width: 90 }}>分区数</th>
                  <th style={{ width: 90 }}>副本数</th>
                  <th style={{ width: 190 }}>操作</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((t) => (
                  <tr
                    key={t.name}
                    className={selectedName === t.name ? "selected" : undefined}
                    onClick={() => setSelectedName(t.name)}
                    onDoubleClick={() => appStore.openTab({ connId, kind: "topic-data", subject: t.name })}
                  >
                    <td>
                      <button
                        type="button"
                        className="link-btn mono"
                        style={{ fontSize: 12.5 }}
                        onClick={(e) => {
                          e.stopPropagation();
                          appStore.openTab({ connId, kind: "topic-data", subject: t.name });
                        }}
                      >
                        {t.name}
                      </button>
                      {t.internal && <span className="mini-badge">内部</span>}
                    </td>
                    <td className="mono">{t.partitionCount}</td>
                    <td className="mono">{t.replicationFactor}</td>
                    <td>
                      <button type="button" className="link-btn" onClick={(e) => { e.stopPropagation(); appStore.openTab({ connId, kind: "topic-data", subject: t.name }); }}>
                        打开数据
                      </button>{" "}
                      <button type="button" className="link-btn" onClick={(e) => { e.stopPropagation(); appStore.openDialog({ kind: "send", connId, topic: t.name, partition: null }); }}>
                        发送消息
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  );
}
