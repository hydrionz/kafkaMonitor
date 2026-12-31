// P-02 连接管理对话框（新建 / 编辑）：安全协议显隐 SASL / TLS、Test 状态机 idle → testing → ok | failed、字段级校验
import { useEffect, useState } from "react";
import { appStore, useAppState } from "../../app/store";
import { Icon } from "../../app/icons";
import { LoadingBlock, Modal } from "../../app/ui";
import { uuid } from "../../app/utils";
import { pickOpenFile, type FileFilter } from "../../app/nativeDialogs";
import { useFileDrop } from "../../app/fileDrop";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/client";
import type { ConnectionDetail, ConnectionDraft, KmError, SaslMechanism, SecretInput, SecurityProtocol, TestResult } from "../../ipc/client";

const CERT_FILTERS: FileFilter[] = [
  { name: "证书 / 私钥 (PEM)", extensions: ["pem", "crt", "cer", "key"] },
  { name: "所有文件", extensions: ["*"] },
];

type ConnForm = {
  name: string;
  note: string;
  bootstrapServers: string;
  securityProtocol: SecurityProtocol;
  saslMechanism: SaslMechanism;
  saslUsername: string;
  saslPassword: string;
  caPath: string;
  clientCertPath: string;
  clientKeyPath: string;
  keyPassword: string;
  verifyHostname: boolean;
};

function buildDraft(form: ConnForm, connId?: string): ConnectionDraft {
  const protocol = form.securityProtocol;
  const draft: ConnectionDraft = {
    id: connId,
    name: form.name.trim(),
    bootstrapServers: form.bootstrapServers.trim(),
    kafkaVersion: "auto",
    securityProtocol: protocol,
    note: form.note,
  };
  if (protocol === "SASL_PLAINTEXT" || protocol === "SASL_SSL") {
    draft.sasl = { mechanism: form.saslMechanism, username: form.saslUsername.trim() };
  }
  if (protocol === "SSL" || protocol === "SASL_SSL") {
    draft.tls = {
      caPath: form.caPath.trim(),
      clientCertPath: form.clientCertPath.trim(),
      clientKeyPath: form.clientKeyPath.trim(),
      verifyHostname: form.verifyHostname,
    };
  }
  return draft;
}

function buildSecrets(form: ConnForm): SecretInput | undefined {
  const s: SecretInput = {};
  if (form.saslPassword) s.saslPassword = form.saslPassword;
  if (form.keyPassword) s.sslKeyPassword = form.keyPassword;
  return Object.keys(s).length ? s : undefined;
}

export function ConnectionDialog({ connId }: { connId?: string }) {
  const st = useAppState();
  const summary = connId ? st.connections.find((c) => c.id === connId) : undefined;
  const cached = connId ? st.connDetails[connId] : undefined;
  const [detail, setDetail] = useState<ConnectionDetail | null>(cached ?? null);
  const [loadError, setLoadError] = useState<string | null>(null);

  useEffect(() => {
    if (!connId || detail) return;
    let alive = true;
    ipc
      .connectionGet(connId)
      .then((d) => {
        if (alive) setDetail(d);
      })
      .catch((e) => {
        if (alive) setLoadError(toKmError(e).message);
      });
    return () => {
      alive = false;
    };
  }, [connId, detail]);

  if (connId && !detail) {
    return (
      <Modal title="编辑连接" width={680} onClose={() => appStore.closeDialog()}>
        {loadError ? (
          <div className="banner error">
            <Icon name="warning" /> {loadError}
          </div>
        ) : (
          <LoadingBlock text="正在读取连接配置…" />
        )}
      </Modal>
    );
  }

  return (
    <ConnectionForm
      key={connId ?? "new"}
      connId={connId}
      detail={detail}
      hasStoredPw={!!summary?.hasSaslPassword}
      hasStoredKeyPw={!!summary?.hasSslKeyPassword}
    />
  );
}

function ConnectionForm(props: { connId?: string; detail: ConnectionDetail | null; hasStoredPw: boolean; hasStoredKeyPw: boolean }) {
  const { connId, detail, hasStoredPw, hasStoredKeyPw } = props;
  const settings = useAppState().settings;
  const timeoutSec = Math.round((settings?.connectTimeoutMs ?? 10000) / 1000);

  const [form, setForm] = useState<ConnForm>(() => ({
    name: detail?.name ?? "",
    note: detail?.note ?? "",
    bootstrapServers: detail?.bootstrapServers ?? "",
    securityProtocol: detail?.securityProtocol ?? "PLAINTEXT",
    saslMechanism: detail?.sasl?.mechanism ?? "PLAIN",
    saslUsername: detail?.sasl?.username ?? "",
    saslPassword: "",
    caPath: detail?.tls?.caPath ?? "",
    clientCertPath: detail?.tls?.clientCertPath ?? "",
    clientKeyPath: detail?.tls?.clientKeyPath ?? "",
    keyPassword: "",
    verifyHostname: detail?.tls?.verifyHostname ?? true,
  }));
  const [test, setTest] = useState<{ status: "idle" | "testing" | "ok" | "failed"; result: TestResult | null }>({ status: "idle", result: null });
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [saving, setSaving] = useState(false);

  const busy = test.status === "testing" || saving;
  const isSasl = form.securityProtocol === "SASL_PLAINTEXT" || form.securityProtocol === "SASL_SSL";
  const isTls = form.securityProtocol === "SSL" || form.securityProtocol === "SASL_SSL";

  const close = () => {
    if (busy) return;
    appStore.closeDialog();
  };

  const update = (patch: Partial<ConnForm>) => {
    setForm((prev) => ({ ...prev, ...patch }));
    setErrors({});
    setTest({ status: "idle", result: null });
  };

  const pickCert = async (field: "caPath" | "clientCertPath" | "clientKeyPath", title: string) => {
    try {
      const p = await pickOpenFile({ title, filters: CERT_FILTERS });
      if (p) update({ [field]: p }); // 取消（null）：不改动字段
    } catch (e) {
      appStore.toast("打开文件对话框失败：" + toKmError(e).message, "error");
    }
  };
  useFileDrop("conn:caPath", (p) => update({ caPath: p }));
  useFileDrop("conn:clientCertPath", (p) => update({ clientCertPath: p }));
  useFileDrop("conn:clientKeyPath", (p) => update({ clientKeyPath: p }));

  const runTest = async (override?: Partial<ConnForm>) => {
    if (busy) return;
    setErrors({});
    const f = override ? { ...form, ...override } : form;
    setTest({ status: "testing", result: null });
    let res: TestResult;
    try {
      res = await ipc.connectionTest(buildDraft(f, connId), buildSecrets(f), uuid());
    } catch (e) {
      const err: KmError = toKmError(e);
      res = { ok: false, elapsedMs: 0, error: err };
    }
    setTest({ status: res.ok ? "ok" : "failed", result: res });
    if (!res.ok && res.error?.field) setErrors({ [res.error.field]: res.error.message });
  };

  const save = async () => {
    if (busy) return;
    setErrors({});
    setSaving(true);
    try {
      const sum = await appStore.saveConnection(buildDraft(form, connId), buildSecrets(form));
      appStore.closeDialog();
      appStore.toast("连接「" + sum.name + "」已保存（配置写入 connections.json，凭据写入操作系统凭据库）", "success");
    } catch (e) {
      const err = toKmError(e);
      if (err.field) setErrors({ [err.field]: err.message });
      appStore.toast("保存失败：" + err.message, "error");
      setSaving(false);
    }
  };

  const testBox = (() => {
    if (test.status === "idle") {
      return (
        <span className="muted">
          测试结果：尚未测试 — 点击「测试连接」验证连通性与认证（与正式连接使用同一连接参数，超时 {timeoutSec}s）
        </span>
      );
    }
    if (test.status === "testing") {
      return (
        <>
          <Icon name="refresh" className="spin" /> 正在测试连接…（超时 {timeoutSec}s）
        </>
      );
    }
    if (test.status === "ok") {
      const r = test.result;
      return (
        <div className="test-ok-title">
          <Icon name="check" /> 连接成功：{r?.brokerCount ?? "-"} 个 Broker
          {r?.clusterId ? " · clusterId " + r.clusterId : ""}（{r?.elapsedMs ?? 0} ms）
        </div>
      );
    }
    const e: KmError = test.result?.error ?? { code: "unknown", message: "测试失败", retryable: false };
    return (
      <>
        <div className="test-fail-title">
          <Icon name="warning" /> {e.message}
        </div>
        {e.hint && <div className="test-fail-hint">建议：{e.hint}</div>}
        {e.raw && (
          <div className="test-fail-raw mono">
            原始错误：{e.raw} · {e.code}
          </div>
        )}
        <div className="test-fail-actions">
          {e.code === "tls_error" && !form.verifyHostname && (
            <button
              type="button"
              className="btn sm"
              onClick={() => {
                update({ verifyHostname: false });
                void runTest({ verifyHostname: false });
              }}
            >
              （慎用）关闭主机名校验并重试
            </button>
          )}
          <button type="button" className="btn sm" disabled={busy} onClick={() => void runTest()}>
            <Icon name="refresh" /> 重试
          </button>
        </div>
      </>
    );
  })();

  return (
    <Modal
      title={connId ? "编辑连接 — " + (detail?.name ?? "") : "新建连接"}
      width={680}
      onClose={close}
      footer={
        <>
          <button type="button" className="btn" disabled={busy} onClick={() => void runTest()}>
            <Icon name={test.status === "testing" ? "refresh" : "play"} className={test.status === "testing" ? "spin" : undefined} />{" "}
            {test.status === "testing" ? "测试中…" : "测试连接"}
          </button>
          <span className="foot-spacer" />
          <button type="button" className="btn" onClick={close}>
            取消
          </button>
          <button type="button" className="btn primary" disabled={busy} onClick={() => void save()}>
            <Icon name={saving ? "refresh" : "save"} className={saving ? "spin" : undefined} /> {saving ? "保存中…" : "保存"}
          </button>
        </>
      }
    >
      <div
        className="form"
        onKeyDown={(e) => {
          if (e.key === "Enter" && e.target instanceof HTMLInputElement) {
            e.preventDefault();
            void runTest();
          }
        }}
      >
        <div className="form-grid">
          <label className="field">
            <span className="field-label">
              连接名称 <b className="req">*</b>
            </span>
            <input className="input" value={form.name} placeholder="如 本地开发集群" onChange={(e) => update({ name: e.target.value })} />
            {errors.name && <span className="err">{errors.name}</span>}
          </label>
          <label className="field">
            <span className="field-label">备注</span>
            <input className="input" value={form.note} placeholder="可选" onChange={(e) => update({ note: e.target.value })} />
          </label>
        </div>
        <label className="field">
          <span className="field-label">
            Bootstrap Servers <b className="req">*</b>
          </span>
          <input
            className="input mono"
            value={form.bootstrapServers}
            placeholder="host1:9092,host2:9092"
            onChange={(e) => update({ bootstrapServers: e.target.value })}
          />
          {errors.bootstrapServers && <span className="err">{errors.bootstrapServers}</span>}
          <span className="hint">host:port，逗号分隔，端口必填（IPv6 如 [::1]:9092）；Kafka 版本自动（ApiVersions 协商，支持 0.11+）</span>
        </label>
        <label className="field">
          <span className="field-label">安全协议</span>
          <select
            className="select"
            style={{ maxWidth: 260 }}
            value={form.securityProtocol}
            onChange={(e) => update({ securityProtocol: e.target.value as SecurityProtocol })}
          >
            <option value="PLAINTEXT">PLAINTEXT</option>
            <option value="SSL">SSL</option>
            <option value="SASL_PLAINTEXT">SASL_PLAINTEXT</option>
            <option value="SASL_SSL">SASL_SSL</option>
          </select>
          <span className="hint">按协议显示对应配置区：PLAINTEXT 无认证；SSL 仅 TLS；SASL_PLAINTEXT / SASL_SSL 需 SASL 机制</span>
        </label>

        {isSasl && (
          <div className="section">
            <div className="section-title">SASL 认证</div>
            <div className="form-grid three">
              <label className="field">
                <span className="field-label">机制</span>
                <select
                  className="select"
                  value={form.saslMechanism}
                  onChange={(e) => update({ saslMechanism: e.target.value as SaslMechanism })}
                >
                  <option value="PLAIN">PLAIN</option>
                  <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                  <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
                </select>
                {errors.saslMechanism && <span className="err">{errors.saslMechanism}</span>}
              </label>
              <label className="field">
                <span className="field-label">用户名</span>
                <input
                  className="input"
                  value={form.saslUsername}
                  placeholder="如 svc-kafka-monitor"
                  autoComplete="off"
                  onChange={(e) => update({ saslUsername: e.target.value })}
                />
                {errors.saslUsername && <span className="err">{errors.saslUsername}</span>}
              </label>
              <label className="field">
                <span className="field-label">密码</span>
                <input
                  className="input"
                  type="password"
                  value={form.saslPassword}
                  placeholder={hasStoredPw ? "已保存，留空保持不变" : "将存入操作系统凭据库"}
                  autoComplete="new-password"
                  onChange={(e) => update({ saslPassword: e.target.value })}
                />
                {errors.saslPassword && <span className="err">{errors.saslPassword}</span>}
              </label>
            </div>
            <span className="hint">
              密码仅写入操作系统凭据库（Windows Credential Manager / macOS Keychain / Linux Secret Service），配置文件与日志不落明文；
              凭据库不可用时降级为每次连接输入，禁止明文落盘。GSSAPI / Kerberos 认证暂不支持。
            </span>
          </div>
        )}

        {isTls && (
          <div className="section">
            <div className="section-title">TLS / SSL（PEM 格式）</div>
            <div className="field">
              <span className="field-label">CA 证书（信任链，支持自签 CA）</span>
              <div className="input-group" data-file-drop="conn:caPath">
                <input
                  className="input mono"
                  value={form.caPath}
                  placeholder="C:\certs\ca.pem"
                  aria-label="CA 证书路径"
                  onChange={(e) => update({ caPath: e.target.value })}
                />
                <button type="button" className="btn" onClick={() => void pickCert("caPath", "选择 CA 证书")}>
                  浏览…
                </button>
              </div>
            </div>
            <div className="form-grid">
              <div className="field">
                <span className="field-label">客户端证书（mTLS，可选）</span>
                <div className="input-group" data-file-drop="conn:clientCertPath">
                  <input
                    className="input mono"
                    value={form.clientCertPath}
                    placeholder="C:\certs\client.pem"
                    aria-label="客户端证书路径"
                    onChange={(e) => update({ clientCertPath: e.target.value })}
                  />
                  <button type="button" className="btn" onClick={() => void pickCert("clientCertPath", "选择客户端证书")}>
                    浏览…
                  </button>
                </div>
              </div>
              <div className="field">
                <span className="field-label">私钥（mTLS，可选）</span>
                <div className="input-group" data-file-drop="conn:clientKeyPath">
                  <input
                    className="input mono"
                    value={form.clientKeyPath}
                    placeholder="C:\certs\client.key"
                    aria-label="私钥路径"
                    onChange={(e) => update({ clientKeyPath: e.target.value })}
                  />
                  <button type="button" className="btn" onClick={() => void pickCert("clientKeyPath", "选择私钥文件")}>
                    浏览…
                  </button>
                </div>
                {errors.clientKeyPath && <span className="err">{errors.clientKeyPath}</span>}
              </div>
            </div>
            <div className="form-grid">
              <label className="field">
                <span className="field-label">私钥口令（如私钥加密）</span>
                <input
                  className="input"
                  type="password"
                  value={form.keyPassword}
                  placeholder={hasStoredKeyPw ? "已保存，留空保持不变" : "可选"}
                  autoComplete="new-password"
                  onChange={(e) => update({ keyPassword: e.target.value })}
                />
              </label>
              <div className="field">
                <span className="field-label">校验设置</span>
                <label className="chk">
                  <input type="checkbox" checked={form.verifyHostname} onChange={(e) => update({ verifyHostname: e.target.checked })} />{" "}
                  校验证书链与主机名（默认开启）
                </label>
              </div>
            </div>
            {!form.verifyHostname && (
              <div className="banner warn sm">
                <Icon name="warning" /> 不安全 TLS：已关闭主机名校验，该连接在树节点中将持续显示警示标记
              </div>
            )}
            <span className="hint">
              可点击「浏览…」选择或把证书/私钥文件直接拖入输入框；双向认证（mTLS）需同时提供客户端证书与私钥；关闭主机名校验需显式勾选。
            </span>
          </div>
        )}

        <div className="p1-row" title="高级客户端属性（如 request.timeout.ms、fetch.max.bytes）暂未开放">
          <Icon name="lock" /> <span>高级客户端属性（暂未开放）</span>
          <input className="input" disabled placeholder="暂未开放" />
        </div>

        <div className={"test-box " + test.status}>{testBox}</div>
      </div>
    </Modal>
  );
}
