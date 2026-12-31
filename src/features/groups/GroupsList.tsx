// P-06 消费组列表：骨架屏加载 / 搜索 / 状态徽标 / 总 Lag / 无提交分区 / 双击进入详情
import { useCallback, useEffect, useState } from "react";
import type { ReactNode } from "react";
import { appStore, useAppState } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { EmptyState, SkeletonTable } from "../../app/ui";
import { fmtInt } from "../../app/utils";
import { toKmError } from "../../ipc/client";
import type { GroupSummary, KmError } from "../../ipc/client";

function stateBadgeClass(state: string): string {
  const s = String(state || "").toLowerCase();
  if (s === "stable") return "green";
  if (s === "empty" || s === "dead") return "gray";
  if (s === "preparingrebalance" || s === "completingrebalance" || s === "assigning" || s === "reconciling") return "amber";
  return "gray";
}

export function GroupsList({ tab, active }: ViewProps) {
  const st = useAppState();
  const connId = tab.connId as string;
  const conn = st.connections.find((c) => c.id === connId);
  const [search, setSearch] = useState("");
  const [debounced, setDebounced] = useState("");
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState<KmError | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const rows = st.caches[connId]?.groups ?? null;

  const load = useCallback(
    async (force: boolean) => {
      setLoading(true);
      setLoadError(null);
      try {
        await appStore.ensureGroups(connId, force);
      } catch (e) {
        setLoadError(toKmError(e));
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

  const q = debounced.trim().toLowerCase();
  const all = rows ?? [];
  const filtered: GroupSummary[] = all.filter((g) => !q || String(g.groupId || "").toLowerCase().includes(q));

  const openDetail = (groupId: string) => appStore.openTab({ connId, kind: "group-detail", subject: groupId || "-" });

  let body: ReactNode;
  if (loading) {
    body = <SkeletonTable cols={7} />;
  } else if (loadError) {
    body = (
      <div className="banner error">
        <div className="banner-main">
          <Icon name="warning" /> <b>加载消费组失败：{loadError.message}</b>
          {loadError.hint && <div className="banner-sub">建议：{loadError.hint}</div>}
        </div>
        <div className="banner-actions">
          <button type="button" className="btn sm" onClick={() => void load(true)}>
            <Icon name="refresh" /> 重试
          </button>
        </div>
      </div>
    );
  } else if (!all.length) {
    body = (
      <EmptyState
        icon="users"
        title="该集群暂无消费组"
        desc="当前集群没有已注册的 Consumer Group（DescribeGroups 返回为空）。"
      />
    );
  } else if (!filtered.length) {
    body = <EmptyState icon="search" title="没有匹配的消费组" desc={"没有 group id 包含「" + debounced + "」的消费组。"} />;
  } else {
    body = (
      <table className="table clickable-rows">
        <thead>
          <tr>
            <th>Group ID</th>
            <th style={{ width: 170 }}>状态</th>
            <th style={{ width: 110 }}>协议</th>
            <th style={{ width: 80 }}>成员数</th>
            <th style={{ width: 110 }}>总 Lag</th>
            <th style={{ width: 130 }}>无提交分区</th>
            <th style={{ width: 110 }}>操作</th>
          </tr>
        </thead>
        <tbody>
          {filtered.map((g) => (
            <tr
              key={g.groupId || "-"}
              className={selected === g.groupId ? "selected" : undefined}
              onClick={() => setSelected(g.groupId)}
              onDoubleClick={() => openDetail(g.groupId)}
            >
              <td>
                <button
                  type="button"
                  className="link-btn mono"
                  style={{ fontSize: 12.5 }}
                  onClick={(e) => {
                    e.stopPropagation();
                    openDetail(g.groupId);
                  }}
                >
                  {g.groupId || "-"}
                </button>
              </td>
              <td>
                <span className={"badge state " + stateBadgeClass(g.state)}>{g.state || "-"}</span>
              </td>
              <td className="mono">{g.protocolType || "-"}</td>
              <td className="mono">{g.memberCount}</td>
              <td className="mono">{g.totalLag == null || !g.lagKnown ? "-" : fmtInt(g.totalLag)}</td>
              <td>
                {g.partitionsWithoutCommit > 0 ? (
                  <span className="warn-text">
                    <Icon name="warning" /> {g.partitionsWithoutCommit}
                  </span>
                ) : (
                  <span className="muted">0</span>
                )}
              </td>
              <td>
                <button
                  type="button"
                  className="link-btn"
                  onClick={(e) => {
                    e.stopPropagation();
                    openDetail(g.groupId);
                  }}
                >
                  查看详情
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    );
  }

  return (
    <div className="view page">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name="users" /> Consumer Groups
          </h1>
          <div className="view-sub">连接 {conn?.name ?? connId} · 手动刷新 · 总 Lag = 可计算分区 lag 之和</div>
        </div>
        <div className="view-actions">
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
              placeholder="搜索 group id…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              aria-label="搜索消费组"
              data-focus-filter
            />
          </span>
          <span className="muted">双击行或点击「查看详情」进入消费组详情</span>
          <span className="dv-spacer" />
          <span className="dv-count">{all.length ? "显示 " + filtered.length + " / " + all.length + " 个" : ""}</span>
        </div>
        <div className="table-wrap">{body}</div>
      </div>
    </div>
  );
}
