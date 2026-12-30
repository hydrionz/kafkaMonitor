// 临时契约类型（过渡模块）—— 对齐 02 v1.2 §7.2 错误模型 / §7.3 命令清单（#1–#31） / §7.4 事件 / §7.5 DTO 形状。
// 契约唯一来源是 Backend 通过 tauri-specta 生成的 src/ipc/bindings.ts；当前 bindings.ts 仍是 W0 样例，故先以本文件过渡。
// 待 bindings.ts 含 31 条命令全量生成后：删除本文件，改为从 ./bindings 重导出类型（client.ts 亦切到生成的 commands.* / events.*）。

export type I64 = string;
export type ContentType = "auto" | "hex" | "string" | "json";
export type SecurityProtocol = "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
export type SaslMechanism = "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512";

export type SecretInput = { saslPassword?: string; sslKeyPassword?: string };

export type ConnectionDraft = {
  id?: string;
  name: string;
  bootstrapServers: string;
  kafkaVersion?: "auto";
  securityProtocol: SecurityProtocol;
  sasl?: { mechanism: SaslMechanism; username: string };
  tls?: {
    caPath?: string;
    clientCertPath?: string;
    clientKeyPath?: string;
    verifyHostname: boolean;
  };
  advancedProps?: Record<string, string>;
  note?: string;
  schemaRegistryId?: string | null;
};

export type ConnectionSummary = {
  id: string;
  name: string;
  bootstrapServers: string;
  securityProtocol: SecurityProtocol;
  hasSaslPassword: boolean;
  hasSslKeyPassword: boolean;
  updatedAt: string;
};

export type ConnectionDetail = ConnectionDraft & { id: string; createdAt: string; updatedAt: string };

export type ClusterInfo = {
  connection_id: string;
  brokerCount: number;
  clusterId: string | null;
};

export type TestResult = {
  ok: boolean;
  brokerCount?: number;
  clusterId?: string | null;
  elapsedMs: number;
  error?: KmError;
};

export type BrokerInfo = { id: number; host: string; port: number; rack: string | null };

export type TopicSummary = {
  name: string;
  partitionCount: number;
  replicationFactor: number;
  internal: boolean;
};

export type PartitionInfo = {
  partition: number;
  leader: number | null;
  replicas: number[];
  isr: number[];
  logStart: I64;
  logEnd: I64;
  sizeBytes: number | null;
};

export type TopicProperties = {
  name: string;
  internal: boolean;
  partitionCount: number;
  replicationFactor: number;
  configs: { name: string; value: string | null; readOnly: boolean; isDefault: boolean }[];
};

export type CreateTopicRequest = {
  name: string;
  partitions: number;
  replicationFactor: number;
  configs: { key: string; value: string }[];
};

export type TopicPrefs = { keyContentType: ContentType; valueContentType: ContentType };

export type GroupSummary = {
  groupId: string;
  state: string;
  protocolType: string;
  memberCount: number;
  totalLag: I64 | null;
  lagKnown: boolean;
  partitionsWithoutCommit: number;
};

export type GroupMember = {
  memberId: string;
  clientId: string;
  host: string;
  assignments: { topic: string; partitions: number[] }[];
};

export type GroupOffsetRow = {
  topic: string;
  partition: number;
  committedOffset: I64 | null;
  logStart: I64;
  logEnd: I64;
  lag: I64 | null;
  status: "ok" | "no_commit" | "expired" | "anomaly";
};

export type Notice = { code: string; message: string };

export type GroupDetail = {
  summary: GroupSummary;
  offsets: GroupOffsetRow[];
  members: GroupMember[];
  notices: Notice[];
};

export type FetchStart =
  | { kind: "oldest" }
  | { kind: "newest" }
  | { kind: "from_offset"; offset: I64 }
  | { kind: "from_timestamp"; timestampMs: number }
  | { kind: "to_timestamp"; timestampMs: number };

export type FetchRequest = {
  job_id: string;
  connection_id: string;
  topic: string;
  partition: number | null;
  start: FetchStart;
  maxPerPartition: number;
};

export type FieldPreview = {
  isNull: boolean;
  length: number;
  mode: "text" | "hex";
  preview: string;
  truncated: boolean;
};

export type HeaderPreview = { key: string; value: FieldPreview };

export type RecordRow = {
  index: number;
  partition: number;
  offset: I64;
  timestampMs: number;
  timestampType: "create" | "append" | "unknown";
  key: FieldPreview;
  value: FieldPreview;
  headers: HeaderPreview[];
};

export type FetchResult = {
  datasetId: string;
  rows: RecordRow[];
  requestedPerPartition: number;
  memoryBudgetHit: boolean;
  notices: Notice[];
};

export type FieldRef = { kind: "key" } | { kind: "value" } | { kind: "header"; index: number };

export type RenderFormat = "auto" | "text" | "hex" | "json" | "xml";

export type RenderedField = {
  content: string;
  totalBytes: number;
  truncated: boolean;
  formatApplied: boolean;
  unavailableReason?: string;
  capabilities: { json: boolean; xml: boolean };
};

export type FilterField = "offset" | "key" | "value" | "header_key" | "header_value";

export type FilterCriteria = { fields: FilterField[]; mode: "substring" | "regex"; query: string };

export type FilterResult = { matchedIndices: number[]; count: number };

export type SaveResult = { bytesWritten: number; path: string };

export type BinaryInput = { isNull: boolean; format: "string" | "hex"; text: string };

export type SingleSendRequest = {
  job_id: string;
  connection_id: string;
  topic: string;
  partition: number | null;
  key: BinaryInput;
  value: BinaryInput;
  headers: { key: string; value: BinaryInput }[];
};

export type SendResult = {
  ok: boolean;
  partition?: number;
  offset?: I64;
  timestampMs?: number;
  error?: KmError;
};

export type BatchSendRequest = {
  job_id: string;
  connection_id: string;
  topic: string;
  partition: number | null;
  mode: "key_value" | "key_only" | "value_only";
  delimiter: string;
  keyFormat: "string" | "hex";
  valueFormat: "string" | "hex";
  lines: string;
};

export type BatchSendResult = {
  jobId: string;
  total: number;
  succeeded: number;
  failed: { lineNo: number; error: KmError }[];
};

export type Settings = {
  defaultFetchCount: number;
  detailRenderLimitBytes: number;
  timestampFormat: string;
  connectTimeoutMs: number;
  sendTimeoutMs: number;
  showInternalTopics: boolean;
  language: "zh-CN";
  logLevel: "info" | "debug";
};

export type UiState = {
  window: { width: number; height: number; x: number | null; y: number | null; maximized: boolean };
  sidebarWidth: number;
  detailRatio: number;
  columnWidths: Record<string, Record<string, number>>;
};

export type AppInfo = {
  version: string;
  os: string;
  configDir: string;
  logDir: string;
};

export type AppNotice = { level: string; message: string; hint?: string };

export type ConnectionStatusEvent = {
  connection_id: string;
  status: "disconnected" | "connecting" | "connected" | "failed";
  error?: KmError;
};

export type JobProgressEvent = {
  job_id: string;
  phase: "fetch" | "send";
  done: number;
  total: number;
};

// ---------------------------------------------------------------------------
// 错误模型（02 §7.2）
// ---------------------------------------------------------------------------
export type ErrorCode =
  | "invalid_input"
  | "invalid_regex"
  | "format_error"
  | "dns_failure"
  | "connection_timeout"
  | "connection_refused"
  | "tls_error"
  | "auth_failed"
  | "authorization_failed"
  | "broker_unavailable"
  | "topic_not_found"
  | "topic_already_exists"
  | "invalid_topic"
  | "invalid_partition_count"
  | "invalid_replication_factor"
  | "message_too_large"
  | "offset_out_of_range"
  | "send_timeout"
  | "too_many_messages_requested"
  | "cancelled"
  | "fetch_timeout"
  | "keyring_unavailable"
  | "config_corrupt"
  | "config_write_failed"
  | "file_io"
  | "schema_registry_error"
  | "unknown";

export type KmError = {
  code: ErrorCode;
  message: string;
  hint?: string;
  raw?: string;
  retryable: boolean;
  field?: string;
  line_no?: number;
};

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
