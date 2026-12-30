// IPC 统一入口：前端只从这里调用后端。
//
// 契约来源：02 §7（30 条命令 / 4 类事件 / KmError / DTO，见 ./types.ts）。
// Backend 通过 tauri-specta 重新生成 ./bindings.ts 后，本文件将改为直接调用生成的 commands.*；
// 当前 bindings.ts 仍是 W0 样例（仅 app_info / sample_notice），因此先用 @tauri-apps/api 的 invoke
// 按 02 §7.3 的命令名调用。
//
// shortcut: 命令参数键的 camelCase / snake_case 命名尚未与 Backend 最终确认，这里对每个顶层键
// 同时发送两种写法（Tauri 会忽略多余键）；待 bindings.ts 生成后删除本兼容层并切到 commands.*。
import { invoke } from "@tauri-apps/api/core";
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type {
  AppInfo,
  AppNotice,
  BatchSendRequest,
  BatchSendResult,
  BrokerInfo,
  ClusterInfo,
  ConnectionDetail,
  ConnectionDraft,
  ConnectionStatusEvent,
  ConnectionSummary,
  CreateTopicRequest,
  FetchRequest,
  FetchResult,
  FilterCriteria,
  FilterResult,
  GroupDetail,
  GroupSummary,
  JobProgressEvent,
  PartitionInfo,
  RenderedField,
  SaveResult,
  SecretInput,
  SendResult,
  Settings,
  SingleSendRequest,
  TestResult,
  TopicPrefs,
  TopicProperties,
  TopicSummary,
  UiState,
} from "./contract";

const toSnake = (k: string) => k.replace(/[A-Z]/g, (m) => "_" + m.toLowerCase());
const toCamel = (k: string) => k.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());

function withArgAliases(args?: Record<string, unknown>): Record<string, unknown> | undefined {
  if (!args) return undefined;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(args)) out[k] = v;
  for (const [k, v] of Object.entries(args)) {
    const snake = toSnake(k);
    if (!(snake in out)) out[snake] = v;
    const camel = toCamel(k);
    if (!(camel in out)) out[camel] = v;
  }
  return out;
}

export function invokeCommand<T>(name: string, args?: Record<string, unknown>): Promise<T> {
  return invoke<T>(name, withArgAliases(args));
}

export type MessageRenderRequest = {
  dataset_id: string;
  index: number;
  field: { kind: "key" } | { kind: "value" } | { kind: "header"; index: number };
  format: "auto" | "text" | "hex" | "json" | "xml";
  limit_bytes?: number;
};

export type MessageFilterRequest = { dataset_id: string; criteria: FilterCriteria };
export type MessageSaveRequest = { dataset_id: string; index: number; field: { kind: "key" } | { kind: "value" } | { kind: "header"; index: number }; path: string };

export const ipc = {
  // 应用信息与设置
  appInfo: () => invokeCommand<AppInfo>("app_info"),
  settingsGet: () => invokeCommand<Settings>("settings_get"),
  settingsUpdate: (patch: Partial<Settings>) => invokeCommand<Settings>("settings_update", { patch }),
  uiStateGet: () => invokeCommand<UiState>("ui_state_get"),
  uiStateSave: (state: UiState) => invokeCommand<void>("ui_state_save", { state }),

  // 连接管理
  connectionsList: () => invokeCommand<ConnectionSummary[]>("connections_list"),
  connectionGet: (id: string) => invokeCommand<ConnectionDetail>("connection_get", { id }),
  connectionSave: (draft: ConnectionDraft, secrets?: SecretInput) =>
    invokeCommand<ConnectionSummary>("connection_save", { draft, secrets: secrets ?? null }),
  connectionDelete: (id: string) => invokeCommand<void>("connection_delete", { id }),
  connectionTest: (draft: ConnectionDraft, secrets: SecretInput | undefined, jobId: string) =>
    invokeCommand<TestResult>("connection_test", { draft, secrets: secrets ?? null, jobId }),
  clusterConnect: (id: string, secrets?: SecretInput) =>
    invokeCommand<ClusterInfo>("cluster_connect", { id, secrets: secrets ?? null }),
  clusterDisconnect: (id: string) => invokeCommand<void>("cluster_disconnect", { id }),

  // 浏览
  clusterBrokers: (connectionId: string) => invokeCommand<BrokerInfo[]>("cluster_brokers", { connectionId }),
  topicsList: (connectionId: string) => invokeCommand<TopicSummary[]>("topics_list", { connectionId }),
  topicPartitions: (connectionId: string, topic: string) =>
    invokeCommand<PartitionInfo[]>("topic_partitions", { connectionId, topic }),
  topicProperties: (connectionId: string, topic: string) =>
    invokeCommand<TopicProperties>("topic_properties", { connectionId, topic }),
  topicCreate: (connectionId: string, req: CreateTopicRequest) =>
    invokeCommand<TopicProperties>("topic_create", { connectionId, req }),
  topicPrefsGet: (connectionId: string, topic: string) =>
    invokeCommand<TopicPrefs>("topic_prefs_get", { connectionId, topic }),
  topicPrefsSave: (connectionId: string, topic: string, prefs: TopicPrefs) =>
    invokeCommand<void>("topic_prefs_save", { connectionId, topic, prefs }),

  // 消费组
  groupsList: (connectionId: string) => invokeCommand<GroupSummary[]>("groups_list", { connectionId }),
  groupDetail: (connectionId: string, groupId: string) =>
    invokeCommand<GroupDetail>("group_detail", { connectionId, groupId }),

  // 消息
  messagesFetch: (req: FetchRequest) => invokeCommand<FetchResult>("messages_fetch", { req }),
  messagesCancel: (jobId: string) => invokeCommand<void>("messages_cancel", { jobId }),
  datasetRelease: (datasetId: string) => invokeCommand<void>("dataset_release", { datasetId }),
  messageRender: (req: MessageRenderRequest) => invokeCommand<RenderedField>("message_render", { req }),
  messagesFilter: (req: MessageFilterRequest) => invokeCommand<FilterResult>("messages_filter", { req }),
  messageSave: (req: MessageSaveRequest) => invokeCommand<SaveResult>("message_save", { req }),

  // 发送
  messageSend: (req: SingleSendRequest) => invokeCommand<SendResult>("message_send", { req }),
  messageSendBatch: (req: BatchSendRequest) => invokeCommand<BatchSendResult>("message_send_batch", { req }),
  // batch_retry / job_close 的入参为 JobRef { job_id }（以 { req } 包装，见 Backend 签名说明）
  batchRetry: (jobId: string) => invokeCommand<BatchSendResult>("batch_retry", { req: { job_id: jobId } }),
  jobClose: (jobId: string) => invokeCommand<void>("job_close", { req: { job_id: jobId } }),
};

// 事件（02 §7.4）
export function onConnectionStatus(cb: (p: ConnectionStatusEvent) => void): Promise<UnlistenFn> {
  return listen<ConnectionStatusEvent>("connection://status", (e) => cb(e.payload));
}
export function onJobProgress(cb: (p: JobProgressEvent) => void): Promise<UnlistenFn> {
  return listen<JobProgressEvent>("job://progress", (e) => cb(e.payload));
}
export function onAppNotice(cb: (p: AppNotice) => void): Promise<UnlistenFn> {
  return listen<AppNotice>("app://notice", (e) => cb(e.payload));
}
