// P-07 创建 Topic 对话框：名称就地校验（含 `.`+`_` 警告）、分区数 / 副本数、配置项、服务端错误翻译并保留表单
import { useEffect, useRef, useState } from "react";
import { appStore, useAppState } from "../../app/store";
import { Icon } from "../../app/icons";
import { Modal } from "../../app/ui";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/contract";
import type { KmError } from "../../ipc/contract";

function nameCheck(name: string): { err: string; warn: string } {
  if (!name) return { err: "请输入 Topic 名称", warn: "" };
  if (name.length > 249) return { err: "Topic 名称过长（" + name.length + " > 249）", warn: "" };
  if (name === "." || name === "..") return { err: "Topic 名称不能为 . 或 ..", warn: "" };
  if (!/^[a-zA-Z0-9._-]+$/.test(name)) return { err: "Topic 名称含非法字符：仅允许 a-zA-Z0-9._-（BR-T01）", warn: "" };
  const warn = name.indexOf(".") >= 0 && name.indexOf("_") >= 0 ? "名称同时包含 . 与 _，可能与内部指标命名冲突（BR-T01 警告）" : "";
  return { err: "", warn };
}

const QUICK_KEYS = ["retention.ms", "cleanup.policy", "compression.type", "max.message.bytes"];

export function CreateTopicDialog({ connId }: { connId: string }) {
  const st = useAppState();
  const brokers = st.caches[connId]?.brokers ?? null;
  const brokerCount = brokers?.length ?? st.connInfo[connId]?.brokerCount ?? 3;

  const [name, setName] = useState("");
  const [partitions, setPartitions] = useState("1");
  const [rf, setRf] = useState("");
  const rfTouched = useRef(false);
  const [configs, setConfigs] = useState<{ key: string; value: string }[]>([{ key: "", value: "" }]);
  const [touched, setTouched] = useState(false);
  const [serverError, setServerError] = useState<KmError | null>(null);
  const [serverField, setServerField] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (brokers == null) {
      void appStore.ensureBrokers(connId).catch(() => undefined);
    }
  }, [connId, brokers]);
  useEffect(() => {
    if (rf === "" && !rfTouched.current) setRf(String(Math.min(3, brokerCount)));
  }, [brokerCount, rf]);

  const nc = nameCheck(name.trim());
  const partsErr = !/^\d+$/.test(partitions.trim()) || Number(partitions) < 1 ? "分区数必须为 ≥1 的整数" : "";
  const rfErr =
    rf.trim() === ""
      ? ""
      : !/^\d+$/.test(rf.trim()) || Number(rf) < 1 || Number(rf) > brokerCount
        ? "副本数须在 1–" + brokerCount + " 之间（可用 Broker 数 " + brokerCount + "）"
        : "";

  const usedKeys: Record<string, number> = {};
  const dups: string[] = [];
  configs.forEach((c) => {
    const k = c.key.trim();
    if (!k) return;
    if (usedKeys[k]) {
      if (!dups.includes(k)) dups.push(k);
    } else usedKeys[k] = 1;
  });

  const close = () => {
    if (!submitting) appStore.closeDialog();
  };

  const submit = async () => {
    if (submitting) return;
    setTouched(true);
    setServerError(null);
    setServerField(null);
    if (nc.err || partsErr || rfErr) return;
    setSubmitting(true);
    try {
      const props = await ipc.topicCreate(connId, {
        name: name.trim(),
        partitions: Number(partitions),
        replicationFactor: Number(rf || Math.min(3, brokerCount)),
        configs: configs.filter((c) => c.key.trim()).map((c) => ({ key: c.key.trim(), value: c.value.trim() })),
      });
      appStore.closeDialog();
      appStore.toast("Topic「" + props.name + "」已创建（" + props.partitionCount + " 分区 · " + props.replicationFactor + " 副本）", "success");
      try {
        await appStore.ensureTopics(connId, true);
      } catch {
        /* 列表刷新失败不影响创建结果 */
      }
      appStore.openTab({ connId, kind: "topic-properties", subject: props.name });
    } catch (e) {
      const err = toKmError(e);
      setServerError(err);
      setServerField(err.field ?? null);
      setSubmitting(false);
    }
  };

  const nameMsg = touched || name !== "" ? (serverField === "name" && serverError ? { err: serverError.message, warn: "" } : nc) : { err: "", warn: "" };

  return (
    <Modal
      title={"创建 Topic — " + appStore.connName(connId)}
      width={600}
      onClose={close}
      footer={
        <>
          <span className="foot-spacer" />
          <button type="button" className="btn" onClick={close}>
            取消
          </button>
          <button type="button" className="btn primary" disabled={submitting} onClick={() => void submit()}>
            <Icon name={submitting ? "refresh" : "plus"} className={submitting ? "spin" : undefined} /> {submitting ? "创建中…" : "创建 Topic"}
          </button>
        </>
      }
    >
      <div
        className="form"
        onKeyDown={(e) => {
          if (e.key === "Enter" && e.target instanceof HTMLInputElement && e.target.type !== "number") {
            e.preventDefault();
            void submit();
          }
        }}
      >
        <label className="field">
          <span className="field-label">
            Topic 名称 <b className="req">*</b>
          </span>
          <input
            className={"input mono" + (nameMsg.err ? " invalid" : "")}
            placeholder="如 orders.events（仅 a-zA-Z0-9._-，长度 1–249）"
            autoComplete="off"
            value={name}
            onChange={(e) => {
              setName(e.target.value);
              setServerError(null);
              setServerField(null);
            }}
          />
          <div className={"field-msg" + (nameMsg.err ? " err" : nameMsg.warn ? " warn" : "")}>{nameMsg.err || nameMsg.warn}</div>
        </label>
        <div className="form-grid">
          <label className="field">
            <span className="field-label">
              分区数 <b className="req">*</b>
            </span>
            <input
              className={"input" + (partsErr ? " invalid" : "")}
              type="number"
              min={1}
              step={1}
              value={partitions}
              onChange={(e) => setPartitions(e.target.value)}
            />
            <span className="hint">≥1 的整数（默认 1，BR-T02）</span>
            {partsErr && <span className="err">{partsErr}</span>}
          </label>
          <label className="field">
            <span className="field-label">
              副本数 <b className="req">*</b>
            </span>
            <input
              className={"input" + (rfErr ? " invalid" : "")}
              type="number"
              min={1}
              max={brokerCount}
              step={1}
              value={rf}
              onChange={(e) => {
                rfTouched.current = true;
                setRf(e.target.value);
              }}
            />
            <span className="hint">范围 1–{brokerCount}（可用 Broker 数：{brokerCount}，BR-T02）</span>
            {rfErr && <span className="err">{rfErr}</span>}
          </label>
        </div>
        <div className="section">
          <div className="section-title">配置项（key = value，可选）</div>
          <div className="quick-chips">
            常用：
            {QUICK_KEYS.map((k) => (
              <button key={k} type="button" className="chip-btn" onClick={() => setConfigs((prev) => [...prev, { key: k, value: "" }])}>
                {k}
              </button>
            ))}
          </div>
          <div>
            {configs.map((c, i) => (
              <div key={i} className="config-row" style={{ marginBottom: 5 }}>
                <input
                  className="input mono"
                  placeholder="key，如 retention.ms"
                  value={c.key}
                  onChange={(e) =>
                    setConfigs((prev) => prev.map((x, idx) => (idx === i ? { key: e.target.value, value: x.value } : x)))
                  }
                />
                <span className="eq">=</span>
                <input
                  className="input mono"
                  placeholder="value，如 604800000"
                  value={c.value}
                  onChange={(e) =>
                    setConfigs((prev) => prev.map((x, idx) => (idx === i ? { key: x.key, value: e.target.value } : x)))
                  }
                />
                <button
                  type="button"
                  className="icon-btn"
                  title="删除该配置项"
                  onClick={() => setConfigs((prev) => (prev.length <= 1 ? [{ key: "", value: "" }] : prev.filter((_, idx) => idx !== i)))}
                >
                  <Icon name="trash" />
                </button>
              </div>
            ))}
          </div>
          <button type="button" className="btn sm" onClick={() => setConfigs((prev) => [...prev, { key: "", value: "" }])}>
            <Icon name="plus" /> 添加配置项
          </button>
          <div className="field-msg warn">
            {dups.length ? "配置项「" + dups.join("、") + "」重复，将以后者为准（覆盖，BR-T02）" : ""}
          </div>
        </div>
        {serverError && (
          <div className="banner error">
            <div className="banner-main">
              <Icon name="warning" /> <b>{serverError.message}</b> <span className="code-badge">{serverError.code}</span>
              {serverError.hint && <div className="banner-sub">建议：{serverError.hint}</div>}
            </div>
          </div>
        )}
      </div>
    </Modal>
  );
}
