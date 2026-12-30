// 保存单条消息（原始字节，MSG-08 / message_save）
import { useState } from "react";
import { appStore } from "../../app/store";
import type { SaveMessageRequest } from "../../app/store";
import { Icon } from "../../app/icons";
import { Modal } from "../../app/ui";
import { fmtBytes, fmtInt } from "../../app/utils";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/client";

export function SaveMessageDialog({ data }: { data: SaveMessageRequest }) {
  const [path, setPath] = useState(data.defaultPath);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const close = () => {
    if (!busy) appStore.closeDialog();
  };

  const save = async () => {
    if (busy) return;
    const p = path.trim();
    if (!p) {
      setError("保存路径不能为空");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      const res = await ipc.messageSave({ dataset_id: data.datasetId, index: data.index, field: data.field, path: p });
      appStore.closeDialog();
      appStore.toast("已保存原始字节 " + fmtBytes(res.bytesWritten) + "（" + fmtInt(res.bytesWritten) + " 字节）→ " + res.path, "success");
    } catch (e) {
      setBusy(false);
      setError(toKmError(e).message);
    }
  };

  return (
    <Modal
      title={"保存原始字节 — " + data.label}
      width={560}
      onClose={close}
      footer={
        <>
          <span className="foot-spacer" />
          <button type="button" className="btn" onClick={close}>
            取消
          </button>
          <button type="button" className="btn primary" disabled={busy} onClick={() => void save()}>
            <Icon name={busy ? "refresh" : "save"} className={busy ? "spin" : undefined} /> {busy ? "保存中…" : "保存"}
          </button>
        </>
      }
    >
      <div className="form">
        <p className="save-intro">
          将选中消息的 <b>{data.label}</b> 以<b>原始字节</b>写入本地文件（<code>message_save</code>）：不做任何格式化或编码转换（BR-M08）；
          保存不受单条显示上限限制，流式写入（BR-M09）。
        </p>
        <label className="field">
          <span className="field-label">保存路径（含文件名）</span>
          <input
            className="input mono"
            value={path}
            onChange={(e) => {
              setPath(e.target.value);
              setError(null);
            }}
            placeholder="输入完整路径，如 C:\Users\me\orders.events-0-1001-value.bin"
          />
          <span className="hint">默认文件名 &lt;topic&gt;-&lt;partition&gt;-&lt;offset&gt;-key|value.bin；默认目录为应用数据目录，可改为任意可写绝对路径（后端要求绝对路径）</span>
        </label>
        {error && <span className="err">{error}</span>}
      </div>
    </Modal>
  );
}
