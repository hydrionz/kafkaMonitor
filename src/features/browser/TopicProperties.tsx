// P-03 Topic Properties 标签页：属性（基本信息 + 内容类型本地设置 + 只读配置项）与分区页签
import { useCallback, useEffect, useState } from "react";
import type { ReactNode } from "react";
import { appStore, useAppState } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { LoadingBlock } from "../../app/ui";
import { fmtBytes } from "../../app/utils";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/contract";
import type { ContentType, KmError, PartitionInfo } from "../../ipc/contract";

const CONTENT_TYPES: [ContentType, string][] = [
  ["auto", "自动（默认）"],
  ["hex", "Hex"],
  ["string", "String"],
  ["json", "JSON"],
];

function approxCount(p: PartitionInfo): string {
  try {
    return (BigInt(p.logEnd) - BigInt(p.logStart)).toString();
  } catch {
    return "-";
  }
}

export function TopicProperties({ tab, active }: ViewProps) {
  const st = useAppState();
  const connId = tab.connId as string;
  const topic = tab.subject;
  const [inner, setInner] = useState<"properties" | "partitions">("properties");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<KmError | null>(null);
  const [draftKey, setDraftKey] = useState<ContentType>("auto");
  const [draftValue, setDraftValue] = useState<ContentType>("auto");
  const [saving, setSaving] = useState(false);

  const cache = st.caches[connId];
  const props = cache?.props[topic] ?? null;
  const partitions = cache?.partitions[topic] ?? null;
  const prefs = appStore.prefsOf(connId, topic);

  const load = useCallback(
    async (force: boolean) => {
      setLoading(true);
      setError(null);
      try {
        await Promise.all([
          appStore.ensureProps(connId, topic, force),
          appStore.ensurePartitions(connId, topic, force),
          appStore.ensurePrefs(connId, topic, force),
        ]);
      } catch (e) {
        setError(toKmError(e));
      }
      setLoading(false);
    },
    [connId, topic],
  );

  useEffect(() => {
    void load(false);
  }, [load]);
  useRefresh(active, () => void load(true));

  useEffect(() => {
    setDraftKey(prefs.keyContentType);
    setDraftValue(prefs.valueContentType);
  }, [prefs.keyContentType, prefs.valueContentType]);

  const dirty = draftKey !== prefs.keyContentType || draftValue !== prefs.valueContentType;

  const savePrefs = async () => {
    if (saving) return;
    setSaving(true);
    try {
      const next = { keyContentType: draftKey, valueContentType: draftValue };
      await ipc.topicPrefsSave(connId, topic, next);
      appStore.setPrefs(connId, topic, next);
      appStore.toast("内容类型偏好已保存（本地 topic-prefs.json），Data 页已同步", "success");
    } catch (e) {
      appStore.toast("保存失败：" + toKmError(e).message, "error");
    }
    setSaving(false);
  };

  const titleBadges = props ? (
    <>
      {props.internal && <span className="badge amber">内部 Topic</span>}
      <span className="badge gray">{props.partitionCount} 分区</span>
      <span className="badge gray">{props.replicationFactor} 副本</span>
    </>
  ) : null;

  let body: ReactNode = null;
  if (loading && !props) {
    body = (
      <div className="card">
        <LoadingBlock text="正在读取 Topic 属性与分区信息…" />
      </div>
    );
  } else if (error && !props) {
    body = (
      <div className="banner error">
        <div className="banner-main">
          <Icon name="warning" /> <b>加载失败：{error.message}</b>
          {error.hint && <div className="banner-sub">建议：{error.hint}</div>}
        </div>
        <div className="banner-actions">
          <button type="button" className="btn sm" onClick={() => void load(true)}>
            <Icon name="refresh" /> 重试
          </button>
        </div>
      </div>
    );
  } else if (inner === "partitions") {
    const parts = partitions ?? [];
    let total = 0n;
    parts.forEach((p) => {
      try {
        total += BigInt(p.logEnd) - BigInt(p.logStart);
      } catch {
        /* ignore */
      }
    });
    body = (
      <div className="card prop-card">
        <div className="card-head">
          <h3 className="card-title">
            Partitions <span className="badge gray">BROWSE-05</span>
          </h3>
          <span className="muted">
            共 {parts.length} 个分区 · 约 {total.toString()} 条 · 单击行打开该分区 Data 页
          </span>
        </div>
        <p className="hint">「约消息数」= End − Start（含控制记录 / 空洞的近似值，BR-B04）；大小不可得时显示 &quot;-&quot;（A6）。</p>
        <div className="table-wrap">
          <table className="table clickable-rows">
            <thead>
              <tr>
                <th>Partition</th>
                <th>Leader</th>
                <th>Replicas</th>
                <th>ISR</th>
                <th>Start Offset</th>
                <th>End Offset</th>
                <th>约消息数</th>
                <th>大小</th>
              </tr>
            </thead>
            <tbody>
              {parts.map((p) => (
                <tr
                  key={p.partition}
                  tabIndex={0}
                  onClick={() => appStore.openTab({ connId, kind: "partition-data", subject: topic, partition: p.partition })}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") appStore.openTab({ connId, kind: "partition-data", subject: topic, partition: p.partition });
                  }}
                >
                  <td className="mono">
                    <b>{p.partition}</b>
                  </td>
                  <td className="mono">{p.leader == null ? "-" : p.leader}</td>
                  <td className="mono">[{p.replicas.join(", ")}]</td>
                  <td className="mono">[{p.isr.join(", ")}]</td>
                  <td className="mono">{p.logStart}</td>
                  <td className="mono">{p.logEnd}</td>
                  <td className="mono">约 {approxCount(p)}</td>
                  <td className="mono">{p.sizeBytes == null ? "-" : fmtBytes(p.sizeBytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    );
  } else if (props) {
    body = (
      <>
        <div className="card prop-card">
          <h3 className="card-title">基本信息</h3>
          <div className="kv-grid">
            <div>
              <span className="k">Topic 名称</span>
              <span className="v mono">{props.name}</span>
            </div>
            <div>
              <span className="k">内部 Topic</span>
              <span className="v">{props.internal ? "是（仅显示内部 Topic 时可见）" : "否"}</span>
            </div>
            <div>
              <span className="k">分区数</span>
              <span className="v mono">{props.partitionCount}</span>
            </div>
            <div>
              <span className="k">副本数</span>
              <span className="v mono">{props.replicationFactor}</span>
            </div>
            <div>
              <span className="k">所属连接</span>
              <span className="v">{appStore.connName(connId)}</span>
            </div>
          </div>
        </div>
        <div className="card prop-card">
          <h3 className="card-title">
            内容类型（本地设置）<span className="badge gray">TOPIC-05 · P0</span>
          </h3>
          <div className="form-row">
            <label className="field-inline">
              Key 格式{" "}
              <select className="select" value={draftKey} onChange={(e) => setDraftKey(e.target.value as ContentType)}>
                {CONTENT_TYPES.map(([v, lb]) => (
                  <option key={v} value={v}>
                    {lb}
                  </option>
                ))}
              </select>
            </label>
            <label className="field-inline">
              Value 格式{" "}
              <select className="select" value={draftValue} onChange={(e) => setDraftValue(e.target.value as ContentType)}>
                {CONTENT_TYPES.map(([v, lb]) => (
                  <option key={v} value={v}>
                    {lb}
                  </option>
                ))}
              </select>
            </label>
            <button type="button" className="btn primary" disabled={!dirty || saving} onClick={() => void savePrefs()}>
              <Icon name={saving ? "refresh" : "save"} className={saving ? "spin" : undefined} /> {saving ? "保存中…" : "保存内容类型"}
            </button>
            {dirty ? <span className="dirty-dot">未保存</span> : <span className="muted">已与本地偏好一致</span>}
          </div>
          <p className="hint">
            仅本地保存（topic-prefs.json），不修改 Broker 端 Topic 配置；按「连接 + Topic」维度持久化（BR-T05 / TOPIC-05）。设置后 Data
            页列表预览与详情默认格式随之变化；Schema 格式（P1）需关联 Schema Registry 后可用（BR-R04）。
          </p>
        </div>
        <div className="card prop-card">
          <div className="card-head">
            <h3 className="card-title">
              Topic 配置项 <span className="badge gray">只读</span>
            </h3>
            <span className="muted">名称 / 值 / 来源（默认 · 自定义）/ 只读</span>
          </div>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th style={{ width: 230 }}>名称</th>
                  <th>值</th>
                  <th style={{ width: 100 }}>来源</th>
                  <th style={{ width: 80 }}>只读</th>
                </tr>
              </thead>
              <tbody>
                {props.configs.map((c) => (
                  <tr key={c.name}>
                    <td className="mono">{c.name}</td>
                    <td className="mono">{c.value ?? "-"}</td>
                    <td>{c.isDefault ? <span className="badge gray">默认</span> : <span className="badge blue">自定义</span>}</td>
                    <td>{c.readOnly ? "只读" : "-"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
        <div className="card prop-card">
          <h3 className="card-title">操作</h3>
          <div className="row-actions">
            <button type="button" className="btn" onClick={() => void load(true)}>
              <Icon name="refresh" /> 刷新
            </button>
            <span className="muted">Delete Records、删除 Topic 属于 P1 功能，本 MVP 不提供入口（02 §5.1）；Edit Topic 配置 / 增加分区为 P2。</span>
          </div>
        </div>
      </>
    );
  }

  return (
    <div className="view page">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name="topic" /> <span className="mono">{topic}</span> {titleBadges}
          </h1>
          <div className="view-sub">Topic Properties · 连接 {appStore.connName(connId)}</div>
        </div>
        <div className="view-actions">
          <button type="button" className="btn" onClick={() => void load(true)}>
            <Icon name="refresh" className={loading ? "spin" : undefined} /> 刷新
          </button>
        </div>
      </div>
      <div className="subtabs" role="tablist">
        <button
          type="button"
          className={"subtab" + (inner === "properties" ? " active" : "")}
          role="tab"
          aria-selected={inner === "properties"}
          onClick={() => setInner("properties")}
        >
          属性 Properties
        </button>
        <button
          type="button"
          className={"subtab" + (inner === "partitions" ? " active" : "")}
          role="tab"
          aria-selected={inner === "partitions"}
          onClick={() => setInner("partitions")}
        >
          分区 Partitions{partitions ? " (" + partitions.length + ")" : ""}
        </button>
      </div>
      <div className="prop-body">{body}</div>
    </div>
  );
}
