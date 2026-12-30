// P-06 消费组详情：分区位点表（ok / 无提交 / 已过期 / 异常）+ 成员与分配 + 重平衡提示（EX-20）
import { useCallback, useEffect, useState } from "react";
import type { ReactNode } from "react";
import { appStore } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { LoadingBlock } from "../../app/ui";
import { fmtInt } from "../../app/utils";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/client";
import type { GroupDetail as GroupDetailData, KmError } from "../../ipc/client";

// bindings.ts 生成值为 "nocommit"（km-core GroupOffsetStatus 的 serde lowercase）；同时兼容文档口径 "no_commit"
const NO_COMMIT_STATUSES = new Set(["nocommit", "no_commit"]);
const isNoCommit = (s: string): boolean => NO_COMMIT_STATUSES.has(s);

const OFFSET_STATUS: Record<string, { label: string; cls: string }> = {
  ok: { label: "ok", cls: "green" },
  nocommit: { label: "无提交", cls: "gray" },
  no_commit: { label: "无提交", cls: "gray" },
  expired: { label: "已过期", cls: "amber" },
  anomaly: { label: "异常", cls: "red" },
};

function stateBadgeClass(state: string): string {
  const s = String(state || "").toLowerCase();
  if (s === "stable") return "green";
  if (s === "empty" || s === "dead") return "gray";
  if (s === "preparingrebalance" || s === "completingrebalance" || s === "assigning" || s === "reconciling") return "amber";
  return "gray";
}

export function GroupDetail({ tab, active }: ViewProps) {
  const connId = tab.connId as string;
  const groupId = tab.subject;
  const [detail, setDetail] = useState<GroupDetailData | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<KmError | null>(null);
  const [inner, setInner] = useState<"offsets" | "members">("offsets");

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setDetail(await ipc.groupDetail(connId, groupId));
    } catch (e) {
      setError(toKmError(e));
    }
    setLoading(false);
  }, [connId, groupId]);

  useEffect(() => {
    void load();
  }, [load]);
  useRefresh(active, () => void load());

  const d = detail;
  const titleBadges = d ? (
    <>
      <span className={"badge state " + stateBadgeClass(d.summary.state)}>{d.summary.state || "-"}</span>
      <span className="badge gray">协议 {d.summary.protocolType || "-"}</span>
      <span className="badge gray">{d.summary.memberCount} 成员</span>
      {d.summary.totalLag != null && <span className="badge blue">总 Lag {fmtInt(d.summary.totalLag)}</span>}
      {d.summary.partitionsWithoutCommit > 0 && (
        <span className="badge amber">
          <Icon name="warning" /> {d.summary.partitionsWithoutCommit} 个分区无提交
        </span>
      )}
    </>
  ) : null;

  let body: ReactNode = null;
  if (!d && loading) {
    body = (
      <div className="card">
        <LoadingBlock text="正在读取消费组位点与成员（group_detail）…" />
      </div>
    );
  } else if (error && !d) {
    body = (
      <div className="banner error">
        <div className="banner-main">
          <Icon name="warning" /> <b>加载消费组详情失败：{error.message}</b>
          {error.hint && <div className="banner-sub">建议：{error.hint}</div>}
        </div>
        <div className="banner-actions">
          <button type="button" className="btn sm" onClick={() => void load()}>
            <Icon name="refresh" /> 重试
          </button>
        </div>
      </div>
    );
  } else if (d) {
    const expired = d.offsets.filter((o) => o.status === "expired").length;
    const anomaly = d.offsets.filter((o) => o.status === "anomaly").length;
    const noCommit = d.offsets.filter((o) => isNoCommit(String(o.status))).length;
    const warnParts: string[] = [];
    if (expired) warnParts.push(expired + " 个分区 committed offset 已过期（小于 log start）");
    if (anomaly) warnParts.push(anomaly + " 个分区 committed offset 异常（大于 log end）");
    if (noCommit) warnParts.push(noCommit + " 个分区无提交（committed 显示 -）");

    let table: ReactNode;
    if (inner === "members") {
      table = d.members.length ? (
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Member ID</th>
                <th style={{ width: 200 }}>Client ID</th>
                <th style={{ width: 140 }}>Host</th>
                <th>分配分区</th>
              </tr>
            </thead>
            <tbody>
              {d.members.map((m) => (
                <tr key={m.memberId}>
                  <td className="mono small" title={m.memberId}>
                    {m.memberId}
                  </td>
                  <td className="mono">{m.clientId}</td>
                  <td className="mono">{m.host}</td>
                  <td>
                    {m.assignments.length ? (
                      m.assignments.map((a) => (
                        <span key={a.topic} className="assign-chip mono">
                          {a.topic}: {a.partitions.join(", ")}
                        </span>
                      ))
                    ) : (
                      <span className="muted">-</span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="empty-state">
          <div className="empty-ico">
            <Icon name="users" />
          </div>
          <div className="empty-title">该消费组当前没有活跃成员</div>
          <div className="empty-desc">消费组状态为 {d.summary.state}；空组（无活跃成员但有提交）仍会展示分区位点（BR-G04）。</div>
        </div>
      );
    } else if (!d.offsets.length) {
      table = (
        <div className="empty-state">
          <div className="empty-ico">
            <Icon name="search" />
          </div>
          <div className="empty-title">该消费组暂无已提交的 offset</div>
          <div className="empty-desc">可能是新建消费组尚未开始消费（无成员、无提交位点）。</div>
        </div>
      );
    } else {
      table = (
        <div className="table-wrap">
          <table className="table clickable-rows">
            <thead>
              <tr>
                <th>Topic</th>
                <th style={{ width: 90 }}>Partition</th>
                <th style={{ width: 130 }}>Committed</th>
                <th style={{ width: 120 }}>Log Start</th>
                <th style={{ width: 120 }}>Log End</th>
                <th style={{ width: 100 }}>Lag</th>
                <th style={{ width: 170 }}>状态</th>
              </tr>
            </thead>
            <tbody>
              {d.offsets.map((o) => {
                const meta = OFFSET_STATUS[String(o.status)] ?? OFFSET_STATUS.nocommit;
                const rowCls =
                  o.status === "expired" ? " row-expired" : o.status === "anomaly" ? " row-anomaly" : isNoCommit(String(o.status)) ? " row-nocommit" : "";
                return (
                  <tr key={o.topic + "-" + o.partition} className={rowCls}>
                    <td className="mono">{o.topic}</td>
                    <td className="mono">{o.partition}</td>
                    <td className="mono">{o.committedOffset == null ? "-" : fmtInt(o.committedOffset)}</td>
                    <td className="mono">{fmtInt(o.logStart)}</td>
                    <td className="mono">{fmtInt(o.logEnd)}</td>
                    <td className="mono">{o.lag == null ? "-" : fmtInt(o.lag)}</td>
                    <td className="status-cell">
                      <span className={"badge " + meta.cls}>{meta.label}</span>
                      {o.status === "expired" && <span className="muted small">committed &lt; start</span>}
                      {o.status === "anomaly" && <span className="muted small">committed &gt; end</span>}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      );
    }

    body = (
      <>
        {d.notices.map((n, i) => (
          <div key={i} className="banner warn">
            <Icon name="warning" /> {n.message}
          </div>
        ))}
        {warnParts.length > 0 && (
          <div className="banner warn sm">
            <Icon name="info" /> {warnParts.join("；")} — 以上分区不计入总 Lag（BR-G02 / BR-G03）。
          </div>
        )}
        <div className="subtabs" role="tablist">
          <button
            type="button"
            className={"subtab" + (inner !== "members" ? " active" : "")}
            role="tab"
            onClick={() => setInner("offsets")}
          >
            分区位点{d.offsets.length ? " (" + d.offsets.length + ")" : ""}
          </button>
          <button
            type="button"
            className={"subtab" + (inner === "members" ? " active" : "")}
            role="tab"
            onClick={() => setInner("members")}
          >
            成员 ({d.members.length})
          </button>
        </div>
        <div className="card">{table}</div>
      </>
    );
  }

  return (
    <div className="view page">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name="users" /> <span className="mono">{groupId}</span> {titleBadges}
          </h1>
          <div className="view-sub">Consumer Group · 连接 {appStore.connName(connId)} · Lag = log end offset − committed offset（BR-G01）</div>
        </div>
        <div className="view-actions">
          <button type="button" className="btn" disabled={loading} onClick={() => void load()}>
            <Icon name="refresh" className={loading ? "spin" : undefined} /> 刷新
          </button>
        </div>
      </div>
      {loading && d && <div className="loading-bar"><span /></div>}
      {body}
    </div>
  );
}
