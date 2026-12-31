// 开始页 / 欢迎页（无标签时的空状态与引导；对应 02 P-01 空状态）
import { appStore, useAppState } from "../../app/store";
import { Icon } from "../../app/icons";
import appIconUrl from "../../assets/app-icon.svg";

export function HomePage() {
  const st = useAppState();
  const info = st.info;
  return (
    <div className="home">
      <div className="home-hero">
        <img className="home-logo" src={appIconUrl} alt="" aria-hidden="true" />
        <div>
          <h1>Kafka Monitor</h1>
          <p>Kafka 开发调试客户端{info ? " · v" + info.version + " · " + info.os : ""}</p>
          <div className="home-badges">
            <span className="badge blue">Topic / Partition 浏览</span>
            <span className="badge gray">消息查看与发送</span>
            <span className="badge gray">Consumer Group Lag</span>
            <span className="badge gray">本地凭据库</span>
          </div>
        </div>
      </div>
      <div className="home-quick">
        <button type="button" className="btn primary" onClick={() => appStore.openDialog({ kind: "connection" })}>
          <Icon name="plus" /> 新建连接
        </button>
        <button type="button" className="btn" onClick={() => appStore.openDialog({ kind: "settings" })}>
          <Icon name="gear" /> 全局设置
        </button>
        <span className="muted">
          连接配置保存在本地；应用启动后连接默认处于「已断开」，由你在左侧 Clusters 树中点击「连接」。
        </span>
      </div>

      <h2 className="home-h">快速开始</h2>
      <div className="nav-grid">
        <div className="nav-card" style={{ cursor: "default" }}>
          <span className="nav-ico">
            <Icon name="plus" />
          </span>
          <span className="nav-body">
            <b>1. 新建连接并测试</b>
            <small>填写 Bootstrap Servers 与认证参数，点击「测试连接」验证连通性后保存</small>
          </span>
        </div>
        <div className="nav-card" style={{ cursor: "default" }}>
          <span className="nav-ico">
            <Icon name="topic" />
          </span>
          <span className="nav-body">
            <b>2. 浏览并读取消息</b>
            <small>在左侧树中展开 Topics / Partitions，打开 Data 页选择读取位置后拉取</small>
          </span>
        </div>
        <div className="nav-card" style={{ cursor: "default" }}>
          <span className="nav-ico">
            <Icon name="send" />
          </span>
          <span className="nav-body">
            <b>3. 发送与查看消费组</b>
            <small>Topic / 分区 Data 页工具栏可发送消息，Consumer Groups 查看 Lag 与成员</small>
          </span>
        </div>
      </div>

      {st.connections.length > 0 && (
        <>
          <h2 className="home-h">已保存的连接</h2>
          <div className="card">
            <table className="table">
              <thead>
                <tr>
                  <th>名称</th>
                  <th>Bootstrap Servers</th>
                  <th style={{ width: 130 }}>安全协议</th>
                  <th style={{ width: 110 }}>状态</th>
                  <th style={{ width: 110 }}>操作</th>
                </tr>
              </thead>
              <tbody>
                {st.connections.map((c) => {
                  const status = appStore.connStatus(c.id).status;
                  const label =
                    status === "connected" ? "已连接" : status === "connecting" ? "连接中…" : status === "failed" ? "失败" : "已断开";
                  return (
                    <tr key={c.id}>
                      <td>
                        <b>{c.name}</b>
                      </td>
                      <td className="mono">{c.bootstrapServers}</td>
                      <td className="mono">{c.securityProtocol}</td>
                      <td>
                        <span className={"status-dot " + status} /> {label}
                      </td>
                      <td>
                        {status === "connected" ? (
                          <button type="button" className="link-btn" onClick={() => void appStore.disconnect(c.id)}>
                            断开
                          </button>
                        ) : (
                          <button
                            type="button"
                            className="link-btn"
                            disabled={status === "connecting"}
                            onClick={() => void appStore.connect(c.id)}
                          >
                            {status === "failed" ? "重试" : "连接"}
                          </button>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </>
      )}

      <div className="home-foot muted">
        本地调试工具 · 不引入遥测、不上传任何数据；凭据仅存入操作系统凭据库；消息内容默认不落盘（仅在你主动保存 / 导出时写入指定路径）。
      </div>
    </div>
  );
}
