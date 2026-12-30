// P-03 Brokers 列表页：Broker ID / Host / Port / Rack（不可得显示 "-"），手动刷新
import { useCallback, useEffect, useState } from "react";
import { appStore, useAppState } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { EmptyState, SkeletonTable } from "../../app/ui";
import { toKmError } from "../../ipc/contract";

export function BrokersList({ tab, active }: ViewProps) {
  const st = useAppState();
  const connId = tab.connId as string;
  const [loading, setLoading] = useState(true);
  const conn = st.connections.find((c) => c.id === connId);
  const brokers = st.caches[connId]?.brokers ?? null;

  const load = useCallback(
    async (force: boolean) => {
      setLoading(true);
      try {
        await appStore.ensureBrokers(connId, force);
      } catch (e) {
        appStore.toast("加载 Brokers 失败：" + toKmError(e).message, "error");
      }
      setLoading(false);
    },
    [connId],
  );

  useEffect(() => {
    void load(false);
  }, [load]);
  useRefresh(active, () => void load(true));

  return (
    <div className="view page">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name="server" /> Brokers
          </h1>
          <div className="view-sub">
            连接 {conn?.name ?? connId} · 手动刷新（BR-B03）· Rack 不可得时显示 &quot;-&quot;（A6）
          </div>
        </div>
        <div className="view-actions">
          <button type="button" className="btn" onClick={() => void load(true)}>
            <Icon name="refresh" className={loading ? "spin" : undefined} /> 刷新
          </button>
        </div>
      </div>
      <div className="card">
        {loading || !brokers ? (
          <SkeletonTable cols={4} />
        ) : brokers.length === 0 ? (
          <EmptyState icon="server" title="没有 Broker 信息" desc="集群返回的 Broker 列表为空。" />
        ) : (
          <div className="table-wrap">
            <table className="table clickable-rows">
              <thead>
                <tr>
                  <th style={{ width: 110 }}>Broker ID</th>
                  <th>Host</th>
                  <th style={{ width: 100 }}>Port</th>
                  <th style={{ width: 130 }}>Rack</th>
                </tr>
              </thead>
              <tbody>
                {brokers.map((b) => (
                  <tr key={b.id} className={tab.highlight === b.id ? "selected" : undefined}>
                    <td className="mono">{b.id}</td>
                    <td className="mono">{b.host}</td>
                    <td className="mono">{b.port}</td>
                    <td className="mono">{b.rack == null ? "-" : b.rack}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
