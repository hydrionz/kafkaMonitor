// 快捷键清单对话框（OPT-07；F1 或顶栏键盘按钮打开）
import { appStore } from "./store";
import { Modal } from "./ui";
import { IS_MAC } from "./WindowChrome";

export function ShortcutsDialog() {
  const mod = IS_MAC ? "⌘" : "Ctrl";
  const rows: [string, string[]][] = [
    ["刷新当前页", ["F5"]],
    ["聚焦过滤 / 搜索框", [mod + "+F"]],
    ["新建连接", [mod + "+N"]],
    ["打开设置", [mod + "+,"]],
    ["关闭当前标签页", [mod + "+W"]],
    ["下一个 / 上一个标签页", [mod + "+Tab", mod + "+Shift+Tab"]],
    ["发送消息（发送对话框中）", [mod + "+Enter"]],
    ["关闭对话框 / 菜单", ["Esc"]],
    ["打开快捷键清单", ["F1"]],
  ];
  return (
    <Modal title="快捷键" width={520} onClose={() => appStore.closeDialog()}>
      <table className="table shortcut-table">
        <thead>
          <tr>
            <th>操作</th>
            <th style={{ width: 210 }}>快捷键</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(([label, keys]) => (
            <tr key={label}>
              <td>{label}</td>
              <td>
                {keys.map((k) => (
                  <kbd key={k} className="kbd">
                    {k}
                  </kbd>
                ))}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="hint shortcuts-note">
        文本输入框聚焦时，上述组合键不会触发对应操作（Ctrl/⌘+Enter 仅在发送对话框中生效；Esc 由当前对话框处理）。若与系统或输入法快捷键冲突，系统/输入法优先。
      </p>
    </Modal>
  );
}
