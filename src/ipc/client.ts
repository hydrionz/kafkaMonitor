// IPC 统一入口：前端只从这里调用后端。
// 契约唯一来源：./bindings.ts（由 tauri-specta 生成：cargo test -p kafka-monitor export_typescript_bindings；不要手改）。
// 本文件仅做薄封装：统一方法命名、可选 secrets → null、返回 null 的命令归一为 void，并重导出生成的 DTO 类型。
import type { UnlistenFn } from "@tauri-apps/api/event";
import { commands, events, tauriEvents } from "./bindings";
import type {
  AppNotice,
  BatchSendRequest,
  ConnectionDraft,
  ConnectionStatusEvent,
  CreateTopicRequest,
  ExportRequest,
  FetchRequest,
  FileLoadTextRequest,
  FilterRequest,
  JobProgressEvent,
  JobRef,
  KmError,
  RenderRequest,
  SaveRequest,
  SecretInput,
  SendFileLoadRequest,
  SettingsPatch,
  SingleSendRequest,
  SortRequest,
  TopicPrefs,
  UiState,
} from "./bindings";

export type * from "./bindings";

const voided = (p: Promise<unknown>): Promise<void> => p.then(() => undefined);

export const ipc = {
  // 应用信息与设置
  appInfo: () => commands.appInfo(),
  settingsGet: () => commands.settingsGet(),
  settingsUpdate: (patch: SettingsPatch) => commands.settingsUpdate(patch),
  uiStateGet: () => commands.uiStateGet(),
  uiStateSave: (state: UiState) => voided(commands.uiStateSave(state)),

  // 连接管理
  connectionsList: () => commands.connectionsList(),
  connectionGet: (id: string) => commands.connectionGet(id),
  connectionSave: (draft: ConnectionDraft, secrets?: SecretInput) => commands.connectionSave(draft, secrets ?? null),
  connectionDelete: (id: string) => voided(commands.connectionDelete(id)),
  connectionTest: (draft: ConnectionDraft, secrets: SecretInput | undefined, jobId: string) =>
    commands.connectionTest(draft, secrets ?? null, jobId),
  clusterConnect: (id: string, secrets?: SecretInput) => commands.clusterConnect(id, secrets ?? null),
  clusterDisconnect: (id: string) => voided(commands.clusterDisconnect(id)),

  // 浏览
  clusterBrokers: (connectionId: string) => commands.clusterBrokers(connectionId),
  topicsList: (connectionId: string) => commands.topicsList(connectionId),
  topicPartitions: (connectionId: string, topic: string) => commands.topicPartitions(connectionId, topic),
  topicProperties: (connectionId: string, topic: string) => commands.topicProperties(connectionId, topic),
  topicCreate: (connectionId: string, req: CreateTopicRequest) => commands.topicCreate(connectionId, req),
  topicPrefsGet: (connectionId: string, topic: string) => commands.topicPrefsGet(connectionId, topic),
  topicPrefsSave: (connectionId: string, topic: string, prefs: TopicPrefs) =>
    voided(commands.topicPrefsSave(connectionId, topic, prefs)),

  // 消费组
  groupsList: (connectionId: string) => commands.groupsList(connectionId),
  groupDetail: (connectionId: string, groupId: string) => commands.groupDetail(connectionId, groupId),

  // 消息
  messagesFetch: (req: FetchRequest) => commands.messagesFetch(req),
  messagesCancel: (jobId: string) => voided(commands.messagesCancel(jobId)),
  datasetRelease: (datasetId: string) => voided(commands.datasetRelease(datasetId)),
  messageRender: (req: RenderRequest) => commands.messageRender(req),
  messagesFilter: (req: FilterRequest) => commands.messagesFilter(req),
  messageSave: (req: SaveRequest) => commands.messageSave(req),
  messagesExport: (req: ExportRequest) => commands.messagesExport(req),
  messagesSort: (req: SortRequest) => commands.messagesSort(req),

  // 发送
  messageSend: (req: SingleSendRequest) => commands.messageSend(req),
  sendFileLoad: (req: SendFileLoadRequest) => commands.sendFileLoad(req),
  fileLoadText: (req: FileLoadTextRequest) => commands.fileLoadText(req),
  messageSendBatch: (req: BatchSendRequest) => commands.messageSendBatch(req),
  batchRetry: (jobId: string) => commands.batchRetry({ job_id: jobId } satisfies JobRef),
  jobClose: (jobId: string) => voided(commands.jobClose({ job_id: jobId } satisfies JobRef)),
};

// 事件（02 §7.4）：connection://status、job://progress、app://notice
export function onConnectionStatus(cb: (p: ConnectionStatusEvent) => void): Promise<UnlistenFn> {
  return events.connectionStatus.listen((e) => cb(e.payload));
}
export function onJobProgress(cb: (p: JobProgressEvent) => void): Promise<UnlistenFn> {
  return events.jobProgress.listen((e) => cb(e.payload));
}
export function onAppNotice(cb: (p: AppNotice) => void): Promise<UnlistenFn> {
  return events.appNotice.listen((e) => cb(e.payload));
}

// 原生文件拖拽（Tauri 内置事件 tauri://drag-*，position 为物理像素）
export type DragPosition = { x: number; y: number };
export type DragDropPayload = { paths: string[]; position: DragPosition };
export function onDragEnter(cb: (p: DragDropPayload) => void): Promise<UnlistenFn> {
  return tauriEvents.dragEnter.listen((e) => cb(e.payload));
}
export function onDragOver(cb: (p: { position: DragPosition }) => void): Promise<UnlistenFn> {
  return tauriEvents.dragOver.listen((e) => cb(e.payload));
}
export function onDragDrop(cb: (p: DragDropPayload) => void): Promise<UnlistenFn> {
  return tauriEvents.dragDrop.listen((e) => cb(e.payload));
}
export function onDragLeave(cb: () => void): Promise<UnlistenFn> {
  return tauriEvents.dragLeave.listen(() => cb());
}

// 错误模型辅助（KmError 类型来自 bindings.ts）
export function isKmError(e: unknown): e is KmError {
  return typeof e === "object" && e !== null && typeof (e as KmError).code === "string" && typeof (e as KmError).message === "string";
}

/** 将任意异常（Tauri reject 的 KmError JSON、Error、字符串）规范化为 KmError。 */
export function toKmError(e: unknown): KmError {
  if (isKmError(e)) return { ...e, retryable: e.retryable === true };
  if (e instanceof Error) {
    return { code: "unknown", message: e.message || "未知错误", retryable: false };
  }
  if (typeof e === "string") {
    try {
      const parsed = JSON.parse(e) as unknown;
      if (isKmError(parsed)) return { ...parsed, retryable: parsed.retryable === true };
    } catch {
      /* ignore */
    }
    return { code: "unknown", message: e || "未知错误", retryable: false };
  }
  return { code: "unknown", message: "未知错误", retryable: false };
}
