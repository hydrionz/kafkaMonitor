// P-04 消息数据页（Topic 级 / 分区级统一组件）：读取条、过滤栏、消息列表、详情面板（Key/Value/Headers 查看器）、空/加载/错误/取消态。
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { PointerEvent as ReactPointerEvent, ReactNode } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { appStore, useAppState, DEFAULT_DETAIL_RATIO } from "../../app/store";
import { useRefresh, type ViewProps } from "../../app/hooks";
import { Icon } from "../../app/icons";
import { EmptyState } from "../../app/ui";
import { fmtBytes, fmtInt, fmtTs, hexOfText, shorten, toDatetimeLocal, tsTypeLabel, uuid } from "../../app/utils";
import { pickSaveFile } from "../../app/nativeDialogs";
import { writeClipboard } from "../../app/clipboard";
import { ipc } from "../../ipc/client";
import { toKmError } from "../../ipc/client";
import type {
  ContentType,
  FetchStart,
  FieldPreview,
  FieldRef,
  FilterField,
  HeaderPreview,
  KmError,
  Notice,
  RecordRow,
  RenderedField,
} from "../../ipc/client";

type ReadPos = "oldest" | "newest" | "from_offset" | "from_timestamp" | "to_timestamp";
type DisplayFormat = "text" | "hex" | "json" | "xml";

type DetailFieldState = { format: DisplayFormat; rendered: RenderedField | null; loading: boolean };
type DetailState = {
  index: number;
  loading: boolean;
  key: DetailFieldState;
  value: DetailFieldState;
  headerIndex: number | null;
  header: DetailFieldState;
};

const FIELD_DEFS: [FilterField, string][] = [
  ["key", "Key"],
  ["value", "Value"],
  ["header_key", "Header Key"],
  ["header_value", "Header Value"],
  ["offset", "Offset"],
];
const RENDER_FORMATS: [DisplayFormat, string][] = [
  ["text", "Text"],
  ["hex", "Hex"],
  ["json", "JSON"],
  ["xml", "XML"],
];

// OPT-02：虚拟滚动与列宽（02 §5.6/§6.1：固定行高 28px、overscan 10、列宽 60–800px，键为页面键 + 列名）
type ColId = "partition" | "offset" | "key" | "value" | "timestamp" | "headers";
type ColWidths = Record<ColId, number>;
const COL_DEFS: { id: ColId; label: string; def: number }[] = [
  { id: "partition", label: "Partition", def: 66 },
  { id: "offset", label: "Offset", def: 84 },
  { id: "key", label: "Key", def: 170 },
  { id: "value", label: "Value", def: 320 },
  { id: "timestamp", label: "Timestamp", def: 186 },
  { id: "headers", label: "Headers", def: 140 },
];
const COL_MIN_W = 60;
const COL_MAX_W = 800;
const ROW_HEIGHT_PX = 28;
const HEADER_HEIGHT_PX = 28;
const CHECK_COL_W = 34;

function widthsFor(stored: Record<string, number> | undefined): ColWidths {
  const out = {} as ColWidths;
  for (const c of COL_DEFS) {
    const v = stored?.[c.id];
    out[c.id] = typeof v === "number" && Number.isFinite(v) ? Math.min(COL_MAX_W, Math.max(COL_MIN_W, v)) : c.def;
  }
  return out;
}

function pickInitialFormat(pref: ContentType, textRendered: RenderedField): DisplayFormat {
  if (pref === "hex") return "hex";
  if (pref === "json") return textRendered.capabilities.json ? "json" : "text";
  if (pref === "string") return "text";
  return textRendered.formatApplied ? "text" : "hex";
}

function displayPreview(fp: FieldPreview, pref: ContentType): { text: string; isNull: boolean; trunc: boolean } {
  if (fp.isNull) return { text: "null", isNull: true, trunc: false };
  if (pref === "hex") {
    if (fp.mode === "hex") return { text: fp.preview, isNull: false, trunc: fp.truncated };
    const { hex, more } = hexOfText(fp.preview, 256);
    const moreAll = more || fp.truncated;
    return { text: hex + (moreAll ? " …" : ""), isNull: false, trunc: moreAll };
  }
  if (pref === "json" && fp.mode === "text") {
    const raw = fp.preview.endsWith("…") ? fp.preview.slice(0, -1) : fp.preview;
    try {
      const v: unknown = JSON.parse(raw);
      if (v !== null && typeof v === "object") return { text: JSON.stringify(v), isNull: false, trunc: fp.truncated };
    } catch {
      /* 非法 JSON：回退自动文本预览 */
    }
  }
  return { text: fp.preview, isNull: false, trunc: fp.truncated };
}

function summarizeHeaders(headers: HeaderPreview[]): { text: string; title: string } {
  if (!headers.length) return { text: "-", title: "" };
  const full = headers.map((h) => h.key + "=" + (h.value.isNull ? "null" : h.value.preview)).join(", ");
  return { text: shorten(full, 80), title: full.replace(/\s+/g, " ").slice(0, 400) };
}

function approxPartitionCount(meta: { logEnd: string; logStart: string } | null): string {
  if (!meta) return "-";
  try {
    return (BigInt(meta.logEnd) - BigInt(meta.logStart)).toString();
  } catch {
    return "-";
  }
}

export function DataView({ tab, active }: ViewProps) {
  const st = useAppState();
  const connId = tab.connId as string;
  const topic = tab.subject;
  const isPartition = tab.kind === "partition-data";
  const partition = tab.partition as number;
  const connName = appStore.connName(connId);
  const settings = st.settings;
  const cache = st.caches[connId];
  const topicSummary = cache?.topics?.find((t) => t.name === topic) ?? null;
  const partitionsMeta = cache?.partitions[topic] ?? null;
  const meta = isPartition && partitionsMeta ? partitionsMeta.find((p) => p.partition === partition) ?? null : null;
  const prefs = appStore.prefsOf(connId, topic);

  const [position, setPosition] = useState<ReadPos>("oldest");
  const [limit, setLimit] = useState(String(settings?.defaultFetchCount ?? 100));
  const [offsetText, setOffsetText] = useState("");
  const [tsValue, setTsValue] = useState(() => toDatetimeLocal(Date.now()));
  const [loading, setLoading] = useState(false);
  const loadingRef = useRef(false);
  const jobIdRef = useRef<string | null>(null);
  const [datasetId, setDatasetId] = useState<string | null>(null);
  const datasetIdRef = useRef<string | null>(null);
  const [rows, setRows] = useState<RecordRow[]>([]);
  const [notices, setNotices] = useState<Notice[]>([]);
  const [memoryHit, setMemoryHit] = useState(false);
  const [fetchInfo, setFetchInfo] = useState<{ count: number; limit: number; elapsedMs: number; datasetId: string } | null>(null);
  const [fetchError, setFetchError] = useState<KmError | null>(null);
  const [cancelled, setCancelled] = useState(false);
  const [inputError, setInputError] = useState<string | null>(null);

  const [filterFields, setFilterFields] = useState<FilterField[]>(["key", "value"]);
  const [filterMode, setFilterMode] = useState<"substring" | "regex">("substring");
  const [filterQuery, setFilterQuery] = useState("");
  const [matched, setMatched] = useState<number[] | null>(null);
  const [filterActive, setFilterActive] = useState(false);
  const [filterError, setFilterError] = useState<KmError | null>(null);

  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  // OPT-04 多选：按 dataset 行索引保存，过滤变化不丢失
  const [selectedSet, setSelectedSet] = useState<Set<number>>(new Set());
  const [detail, setDetail] = useState<DetailState | null>(null);
  const detailCache = useRef<Map<string, RenderedField>>(new Map());
  const selectSeq = useRef(0);

  // OPT-03 表头排序：未排序 → 升序 → 降序 → 取消（走后端 messages_sort，仅对当前命中集合生效）
  const [sort, setSort] = useState<{ column: ColId; desc: boolean } | null>(null);
  const [sortResult, setSortResult] = useState<{ base: number[]; indices: number[] } | null>(null);
  const [sortPending, setSortPending] = useState(false);
  const sortSeq = useRef(0);

  // 列表 / 详情 水平分隔条：比例持久化到 ui_state.detailRatio（双击复位到默认 0.4）
  const [detailRatio, setDetailRatioLocal] = useState<number>(st.detailRatio);
  const ratioRef = useRef(detailRatio);
  const splitRef = useRef<HTMLDivElement>(null);
  const splitDragRef = useRef<{ startY: number; startH: number; containerH: number } | null>(null);
  const [splitResizing, setSplitResizing] = useState(false);
  useEffect(() => {
    ratioRef.current = st.detailRatio;
    setDetailRatioLocal(st.detailRatio);
  }, [st.detailRatio]);
  const applyRatio = (r: number) => {
    ratioRef.current = r;
    setDetailRatioLocal(r);
  };
  const onSplitterDown = (e: ReactPointerEvent<HTMLDivElement>) => {
    if (e.button !== 0) return;
    const split = splitRef.current;
    if (!split) return;
    const rect = split.getBoundingClientRect();
    if (rect.height <= 0) return;
    e.preventDefault();
    const detailEl = split.querySelector<HTMLElement>(".dv-detail");
    try {
      (e.currentTarget as HTMLElement).setPointerCapture(e.pointerId);
    } catch {
      /* 指针捕获不可用（如合成事件）时仍由元素上的后续事件继续拖动 */
    }
    splitDragRef.current = {
      startY: e.clientY,
      startH: detailEl ? detailEl.getBoundingClientRect().height : rect.height * ratioRef.current,
      containerH: rect.height,
    };
    setSplitResizing(true);
  };
  const onSplitterMove = (e: ReactPointerEvent<HTMLDivElement>) => {
    const d = splitDragRef.current;
    if (!d) return;
    // 约束：详情区最少约 110px、列表最少约 150px；容器过小时退化为 0.5
    let minRatio = 110 / d.containerH;
    let maxRatio = 1 - 150 / d.containerH;
    if (minRatio > maxRatio) {
      minRatio = 0.5;
      maxRatio = 0.5;
    }
    const raw = (d.startH + (d.startY - e.clientY)) / d.containerH;
    applyRatio(Math.min(maxRatio, Math.max(minRatio, Math.round(raw * 1000) / 1000)));
  };
  const onSplitterEnd = (e: ReactPointerEvent<HTMLDivElement>) => {
    if (!splitDragRef.current) return;
    splitDragRef.current = null;
    setSplitResizing(false);
    try {
      (e.currentTarget as HTMLElement).releasePointerCapture(e.pointerId);
    } catch {
      /* ignore */
    }
    appStore.setDetailRatio(ratioRef.current);
  };
  const resetDetailRatio = () => {
    applyRatio(DEFAULT_DETAIL_RATIO);
    appStore.setDetailRatio(DEFAULT_DETAIL_RATIO);
  };

  const staleVersion = st.topicStale[connId + "|" + topic] ?? 0;
  const lastSeenStale = useRef(staleVersion);
  const [stale, setStale] = useState(false);
  useEffect(() => {
    if (staleVersion !== lastSeenStale.current) {
      lastSeenStale.current = staleVersion;
      setStale(true);
    }
  }, [staleVersion]);

  // 加载 prefs / partitions / topics 元数据；卸载（关闭标签页）时释放数据集
  useEffect(() => {
    let alive = true;
    void Promise.all([appStore.ensurePrefs(connId, topic), appStore.ensurePartitions(connId, topic), appStore.ensureTopics(connId)]).catch((e) => {
      if (alive) appStore.toast("加载 Topic 元数据失败：" + toKmError(e).message, "error");
    });
    return () => {
      alive = false;
      const ds = datasetIdRef.current;
      if (ds) {
        datasetIdRef.current = null;
        void ipc.datasetRelease(ds).catch(() => undefined);
      }
    };
  }, [connId, topic]);

  const doFetch = useCallback(async (): Promise<boolean> => {
    if (loadingRef.current) return false;
    setInputError(null);
    const limitNum = Number(limit);
    if (!Number.isInteger(limitNum) || limitNum < 1 || limitNum > 1000) {
      setInputError("条数必须为 1–1000 的整数");
      return false;
    }
    const partCount = isPartition ? 1 : topicSummary?.partitionCount ?? partitionsMeta?.length ?? 1;
    if (!isPartition && partCount * limitNum > 10000) {
      setInputError("分区数 × 条数 = " + partCount * limitNum + "，超过 10,000 上限：请调小条数（当前分区数 " + partCount + "）");
      return false;
    }
    let start: FetchStart;
    if (position === "oldest") start = { kind: "oldest" };
    else if (position === "newest") start = { kind: "newest" };
    else if (position === "from_offset") {
      if (!isPartition) {
        setInputError("From Offset 仅在分区级可用");
        return false;
      }
      const t = offsetText.trim();
      if (!/^\d+$/.test(t)) {
        setInputError("Offset 必须为非负整数（如 1005），当前输入无效");
        return false;
      }
      start = { kind: "from_offset", offset: t };
    } else {
      const ms = tsValue ? new Date(tsValue).getTime() : NaN;
      if (!Number.isFinite(ms)) {
        setInputError("请选择有效的日期时间");
        return false;
      }
      start = { kind: position, timestampMs: ms };
    }
    if (appStore.connStatus(connId).status !== "connected") {
      setFetchError({
        code: "broker_unavailable",
        message: "连接已断开，无法拉取消息",
        hint: "请先在左侧 Clusters 树中重新连接「" + connName + "」后重试",
        retryable: true,
      });
      return false;
    }
    const jobId = uuid();
    jobIdRef.current = jobId;
    loadingRef.current = true;
    setLoading(true);
    setCancelled(false);
    setFetchError(null);
    appStore.registerTask(jobId, "拉取 " + topic + (isPartition ? " / 分区 " + partition : "（主题级）"), () => {
      void ipc.messagesCancel(jobId).catch(() => undefined);
    });
    const t0 = performance.now();
    try {
      const res = await ipc.messagesFetch({
        job_id: jobId,
        connection_id: connId,
        topic,
        partition: isPartition ? partition : null,
        start,
        maxPerPartition: limitNum,
      });
      const elapsedMs = Math.round(performance.now() - t0);
      const old = datasetIdRef.current;
      datasetIdRef.current = res.datasetId;
      setDatasetId(res.datasetId);
      setRows(res.rows);
      setNotices(res.notices);
      setMemoryHit(res.memoryBudgetHit);
      setFetchInfo({ count: res.rows.length, limit: limitNum, elapsedMs, datasetId: res.datasetId });
      detailCache.current.clear();
      setDetail(null);
      setSelectedIndex(null);
      setSelectedSet(new Set());
      setSort(null);
      setSortResult(null);
      setSortPending(false);
      sortSeq.current++;
      setMatched(null);
      setFilterActive(false);
      setFilterError(null);
      lastSeenStale.current = appStore.topicStaleVersion(connId, topic);
      setStale(false);
      if (old) void ipc.datasetRelease(old).catch(() => undefined);
      loadingRef.current = false;
      jobIdRef.current = null;
      setLoading(false);
      appStore.unregisterTask(jobId);
      return true;
    } catch (e) {
      const err = toKmError(e);
      loadingRef.current = false;
      jobIdRef.current = null;
      setLoading(false);
      appStore.unregisterTask(jobId);
      if (err.code === "cancelled") setCancelled(true);
      else setFetchError(err);
      return false;
    }
  }, [limit, isPartition, topicSummary, partitionsMeta, position, offsetText, tsValue, connId, connName, topic, partition]);

  useRefresh(active, () => void doFetch());

  // 客户端过滤：200 ms 防抖；非法正则保留上次有效结果（EX-13）
  useEffect(() => {
    if (!datasetId) {
      setMatched(null);
      setFilterActive(false);
      setFilterError(null);
      return;
    }
    if (!filterQuery || filterFields.length === 0) {
      setMatched(null);
      setFilterActive(false);
      setFilterError(null);
      return;
    }
    const dsId = datasetId;
    const timer = window.setTimeout(() => {
      void ipc
        .messagesFilter({ dataset_id: dsId, criteria: { fields: filterFields, mode: filterMode, query: filterQuery } })
        .then((res) => {
          if (datasetIdRef.current !== dsId) return;
          setMatched(res.matchedIndices);
          setFilterActive(true);
          setFilterError(null);
        })
        .catch((e) => {
          if (datasetIdRef.current !== dsId) return;
          setFilterError(toKmError(e));
        });
    }, 200);
    return () => window.clearTimeout(timer);
  }, [datasetId, filterQuery, filterMode, filterFields]);

  const cancelFetch = () => {
    const id = jobIdRef.current;
    if (id) void ipc.messagesCancel(id).catch(() => undefined);
  };

  // -------------------------------------------------------------------------
  // 详情渲染（message_render + 会话级缓存）
  // -------------------------------------------------------------------------
  const renderFieldCached = useCallback(async (dsId: string, index: number, field: FieldRef, format: DisplayFormat): Promise<RenderedField> => {
    const limitBytes = appStore.state.settings?.detailRenderLimitBytes ?? 1048576;
    const key = dsId + "|" + index + "|" + field.kind + "|" + (field.kind === "header" ? field.index : "") + "|" + format + "|" + limitBytes;
    const hit = detailCache.current.get(key);
    if (hit) return hit;
    const r = await ipc.messageRender({
      dataset_id: dsId,
      index,
      field,
      format,
      limit_bytes: limitBytes,
    });
    detailCache.current.set(key, r);
    return r;
  }, []);

  const selectRow = async (index: number) => {
    const dsId = datasetIdRef.current;
    if (!dsId || !rows[index]) return;
    const seq = ++selectSeq.current;
    setSelectedIndex(index);
    setDetail({
      index,
      loading: true,
      key: { format: "text", rendered: null, loading: true },
      value: { format: "text", rendered: null, loading: true },
      headerIndex: null,
      header: { format: "text", rendered: null, loading: false },
    });
    try {
      const [kText, vText] = await Promise.all([
        renderFieldCached(dsId, index, { kind: "key" }, "text"),
        renderFieldCached(dsId, index, { kind: "value" }, "text"),
      ]);
      const kf = pickInitialFormat(prefs.keyContentType, kText);
      const vf = pickInitialFormat(prefs.valueContentType, vText);
      const [kr, vr] = await Promise.all([
        kf === "text" ? kText : renderFieldCached(dsId, index, { kind: "key" }, kf),
        vf === "text" ? vText : renderFieldCached(dsId, index, { kind: "value" }, vf),
      ]);
      if (selectSeq.current !== seq || datasetIdRef.current !== dsId) return;
      setDetail({
        index,
        loading: false,
        key: { format: kf, rendered: kr, loading: false },
        value: { format: vf, rendered: vr, loading: false },
        headerIndex: null,
        header: { format: "text", rendered: null, loading: false },
      });
    } catch (e) {
      if (selectSeq.current === seq) {
        setDetail(null);
        appStore.toast("渲染失败：" + toKmError(e).message, "error");
      }
    }
  };

  const setFormat = async (scope: "key" | "value", fmt: DisplayFormat) => {
    const d = detail;
    const dsId = datasetIdRef.current;
    if (!d || d.loading || !dsId) return;
    const cur = d[scope];
    if (cur.format === fmt || cur.loading) return;
    const caps = cur.rendered?.capabilities;
    if (fmt === "json" && !(caps?.json ?? false)) return;
    if (fmt === "xml" && !(caps?.xml ?? false)) return;
    const index = d.index;
    setDetail({
      ...d,
      [scope]: { format: fmt, rendered: cur.rendered, loading: true },
    } as DetailState);
    try {
      const r = await renderFieldCached(dsId, index, { kind: scope }, fmt);
      if (datasetIdRef.current !== dsId) return;
      setDetail((prev) => (prev && prev.index === index ? { ...prev, [scope]: { format: fmt, rendered: r, loading: false } } : prev));
    } catch (e) {
      appStore.toast("渲染失败：" + toKmError(e).message, "error");
      setDetail((prev) => (prev && prev.index === index ? { ...prev, [scope]: { format: cur.format, rendered: cur.rendered, loading: false } } : prev));
    }
  };

  const toggleHeader = async (hi: number) => {
    const d = detail;
    const dsId = datasetIdRef.current;
    if (!d || d.loading || !dsId) return;
    const row = rows[d.index];
    if (!row || !row.headers[hi]) return;
    if (d.headerIndex === hi) {
      setDetail({ ...d, headerIndex: null, header: { format: "text", rendered: null, loading: false } });
      return;
    }
    const index = d.index;
    setDetail({ ...d, headerIndex: hi, header: { format: "text", rendered: null, loading: true } });
    try {
      const r = await renderFieldCached(dsId, index, { kind: "header", index: hi }, "text");
      if (datasetIdRef.current !== dsId) return;
      setDetail((prev) => (prev && prev.index === index && prev.headerIndex === hi ? { ...prev, header: { format: "text", rendered: r, loading: false } } : prev));
    } catch (e) {
      appStore.toast("渲染失败：" + toKmError(e).message, "error");
    }
  };

  const setHeaderFormat = async (fmt: DisplayFormat) => {
    const d = detail;
    const dsId = datasetIdRef.current;
    if (!d || d.loading || d.headerIndex == null || !dsId) return;
    const cur = d.header;
    if (cur.format === fmt || cur.loading) return;
    const caps = cur.rendered?.capabilities;
    if (fmt === "json" && !(caps?.json ?? false)) return;
    if (fmt === "xml" && !(caps?.xml ?? false)) return;
    const hi = d.headerIndex;
    const index = d.index;
    setDetail({ ...d, header: { format: fmt, rendered: cur.rendered, loading: true } });
    try {
      const r = await renderFieldCached(dsId, index, { kind: "header", index: hi }, fmt);
      if (datasetIdRef.current !== dsId) return;
      setDetail((prev) => (prev && prev.index === index && prev.headerIndex === hi ? { ...prev, header: { format: fmt, rendered: r, loading: false } } : prev));
    } catch (e) {
      appStore.toast("渲染失败：" + toKmError(e).message, "error");
      setDetail((prev) => (prev && prev.index === index && prev.headerIndex === hi ? { ...prev, header: cur } : prev));
    }
  };

  // -------------------------------------------------------------------------
  // 派生数据
  // -------------------------------------------------------------------------
  // 当前命中集合（无过滤 = 全部已加载行；有过滤 = messages_filter 命中索引）
  const baseIndices = useMemo(() => {
    if (filterActive && matched) return matched;
    return rows.map((_, i) => i);
  }, [filterActive, matched, rows]);

  // OPT-03：对当前命中集合走后端 messages_sort；过滤变化后按同一列/方向重新排序（不重新请求 Kafka）
  useEffect(() => {
    const dsId = datasetIdRef.current;
    if (!sort || !datasetId || !dsId) {
      setSortResult(null);
      setSortPending(false);
      return;
    }
    const seq = ++sortSeq.current;
    let timer: number | null = window.setTimeout(() => {
      if (sortSeq.current === seq) setSortPending(true);
    }, 200);
    void ipc
      .messagesSort({ dataset_id: datasetId, indices: baseIndices, column: sort.column, desc: sort.desc })
      .then((res) => {
        if (sortSeq.current !== seq || datasetIdRef.current !== datasetId) return;
        if (timer != null) window.clearTimeout(timer);
        timer = null;
        setSortResult({ base: baseIndices, indices: res.indices });
        setSortPending(false);
      })
      .catch((e) => {
        if (sortSeq.current !== seq) return;
        if (timer != null) window.clearTimeout(timer);
        timer = null;
        setSortPending(false);
        setSortResult(null);
        appStore.toast("排序失败：" + toKmError(e).message, "error");
      });
    return () => {
      if (timer != null) window.clearTimeout(timer);
    };
  }, [datasetId, baseIndices, sort]);

  const visibleIndices = sort && sortResult && sortResult.base === baseIndices ? sortResult.indices : baseIndices;

  const jobProgress = loading && jobIdRef.current ? st.jobProgress[jobIdRef.current] ?? null : null;
  const limitMiB = settings ? settings.detailRenderLimitBytes / 1048576 : 1;
  const tsFormat = settings?.timestampFormat ?? "yyyy-MM-dd HH:mm:ss.SSS";

  // -------------------------------------------------------------------------
  // OPT-02 虚拟滚动（@tanstack/react-virtual，固定行高 28px / overscan 10）与列宽拖拽记忆
  // -------------------------------------------------------------------------
  const columnKey = isPartition
    ? "partition-data:" + connId + ":" + topic + ":" + partition
    : "topic-data:" + connId + ":" + topic;
  const listRef = useRef<HTMLDivElement>(null);
  const [listWidth, setListWidth] = useState(0);
  const [colWidths, setColWidths] = useState<ColWidths>(() => widthsFor(st.columnWidths[columnKey]));
  const colWidthsRef = useRef(colWidths);
  colWidthsRef.current = colWidths;
  const [colResizing, setColResizing] = useState(false);
  const colResizeRef = useRef<{ id: ColId; startX: number; startW: number; scale: number } | null>(null);

  useEffect(() => {
    const el = listRef.current;
    if (!el) return;
    const update = () => setListWidth(el.clientWidth);
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const cols = useMemo(() => COL_DEFS.filter((c) => !isPartition || c.id !== "partition"), [isPartition]);
  const sumBaseW = cols.reduce((a, c) => a + colWidths[c.id], 0);
  const layoutW = Math.max(sumBaseW + CHECK_COL_W, listWidth);
  const widthScale = (layoutW - CHECK_COL_W) / sumBaseW;
  const gridTemplate = CHECK_COL_W + "px " + cols.map((c) => (colWidths[c.id] * widthScale).toFixed(2) + "px").join(" ");

  const startColResize = (e: ReactPointerEvent<HTMLSpanElement>, id: ColId) => {
    if (e.button !== 0) return;
    e.preventDefault();
    e.stopPropagation();
    try {
      (e.currentTarget as HTMLElement).setPointerCapture(e.pointerId);
    } catch {
      /* 指针捕获不可用（合成事件）时后续事件仍可由元素继续拖动 */
    }
    colResizeRef.current = { id, startX: e.clientX, startW: colWidthsRef.current[id], scale: widthScale };
    setColResizing(true);
  };
  const moveColResize = (e: ReactPointerEvent<HTMLSpanElement>) => {
    const d = colResizeRef.current;
    if (!d) return;
    const w = Math.min(COL_MAX_W, Math.max(COL_MIN_W, Math.round(d.startW + (e.clientX - d.startX) / d.scale)));
    setColWidths((prev) => (prev[d.id] === w ? prev : { ...prev, [d.id]: w }));
  };
  const endColResize = (e: ReactPointerEvent<HTMLSpanElement>) => {
    if (!colResizeRef.current) return;
    colResizeRef.current = null;
    setColResizing(false);
    try {
      (e.currentTarget as HTMLElement).releasePointerCapture(e.pointerId);
    } catch {
      /* ignore */
    }
    appStore.setColumnWidths(columnKey, { ...colWidthsRef.current });
  };

  const showTable = !!datasetId && rows.length > 0 && !(filterActive && matched !== null && matched.length === 0);
  const rowVirtualizer = useVirtualizer({
    count: showTable ? visibleIndices.length : 0,
    getScrollElement: () => listRef.current,
    estimateSize: () => ROW_HEIGHT_PX,
    overscan: 10,
    scrollMargin: HEADER_HEIGHT_PX,
    getItemKey: (i) => visibleIndices[i] ?? i,
  });

  useEffect(() => {
    listRef.current?.scrollTo({ top: 0 });
  }, [datasetId]);

  const clickSort = (column: ColId) => {
    setSort((prev) => (!prev || prev.column !== column ? { column, desc: false } : !prev.desc ? { column, desc: true } : null));
  };
  useEffect(() => {
    listRef.current?.scrollTo({ top: 0 });
  }, [sort]);

  // OPT-04 多选（表头全选作用于当前命中集合；不可见选中行仍计入导出）
  const selectedCount = selectedSet.size;
  const allInBaseSelected = baseIndices.length > 0 && baseIndices.every((i) => selectedSet.has(i));
  const someInBaseSelected = baseIndices.some((i) => selectedSet.has(i));
  const hiddenSelectedCount = useMemo(() => {
    if (!selectedSet.size) return 0;
    const cur = new Set(baseIndices);
    let n = 0;
    selectedSet.forEach((i) => {
      if (!cur.has(i)) n++;
    });
    return n;
  }, [selectedSet, baseIndices]);
  const toggleSelect = (idx: number) => {
    setSelectedSet((prev) => {
      const next = new Set(prev);
      if (next.has(idx)) next.delete(idx);
      else next.add(idx);
      return next;
    });
  };
  const toggleSelectAll = () => {
    setSelectedSet((prev) => {
      const next = new Set(prev);
      if (allInBaseSelected) baseIndices.forEach((i) => next.delete(i));
      else baseIndices.forEach((i) => next.add(i));
      return next;
    });
  };
  const openExportDialog = () => {
    const dsId = datasetIdRef.current;
    if (!dsId || !rows.length) return;
    const indices = selectedCount > 0 ? Array.from(selectedSet) : baseIndices;
    if (!indices.length) return;
    const payloadBytes = indices.reduce((sum, i) => {
      const r = rows[i];
      if (!r) return sum;
      return sum + r.key.length + r.value.length + r.headers.reduce((a, h) => a + h.value.length, 0);
    }, 0);
    const d = new Date();
    const p2 = (n: number) => String(n).padStart(2, "0");
    const stamp =
      d.getFullYear() + p2(d.getMonth() + 1) + p2(d.getDate()) + "-" + p2(d.getHours()) + p2(d.getMinutes()) + p2(d.getSeconds());
    appStore.openDialog({
      kind: "export",
      data: {
        datasetId: dsId,
        topic,
        indices,
        payloadBytes,
        totalLoaded: rows.length,
        datasetTruncated: memoryHit,
        dir: appStore.state.info?.configDir ?? "",
        baseName: topic + "-export-" + stamp,
      },
    });
  };

  // -------------------------------------------------------------------------
  // JSX 片段
  // -------------------------------------------------------------------------
  const isEmptyDataset = !!datasetId && rows.length === 0;
  const noFilterMatch = !!datasetId && rows.length > 0 && filterActive && matched !== null && matched.length === 0;

  function emptyReason(): ReactNode {
    const special = notices.filter((n) => ["NO_MESSAGES_AFTER", "NO_MESSAGES_BEFORE", "EMPTY_PARTITION", "OFFSET_OUT_OF_RANGE", "OFFSET_CLAMPED"].includes(n.code));
    if (special.length) return <>{special.map((n, i) => <span key={i}>{n.message}{i < special.length - 1 && <br />}</span>)}</>;
    return "该读取条件下没有返回任何消息。" + (isPartition ? "可尝试调整 Offset 或时间范围（当前分区范围见上方元数据）。" : "可尝试切换 Oldest / Newest 或调整时间范围。");
  }

  let listBody: ReactNode;
  if (loading && !datasetId) {
    listBody = <EmptyState icon="refresh" spin title="正在拉取消息…" desc={"每分区最多 " + limit + " 条 · 可点击「取消」中止"} />;
  } else if (!datasetId) {
    listBody = (
      <EmptyState
        icon="topic"
        title="尚未拉取消息"
        desc={
          "选择读取位置与条数后点击「拉取」。" +
          (isPartition
            ? "分区级支持 Oldest / Newest / From Offset / From Timestamp / To Timestamp。"
            : "主题级读取每个分区最多 N 条后按时间升序合并；From Offset 仅分区级可用。")
        }
      />
    );
  } else if (isEmptyDataset) {
    listBody = <EmptyState icon="search" title="没有消息" desc={emptyReason()} />;
  } else if (noFilterMatch) {
    listBody = (
      <EmptyState
        icon="search"
        title="没有匹配的消息"
        desc={"命中 0 / " + fmtInt(rows.length) + " 条 · 试试调整关键字、字段选择或切换 子串 / 正则 模式"}
      />
    );
  } else {
    listBody = (
      <div
        className={"msg-table" + (colResizing ? " col-resizing" : "")}
        role="table"
        aria-label="消息列表"
        style={{ width: layoutW.toFixed(2) + "px" }}
      >
        <div className="msg-head" role="row" style={{ gridTemplateColumns: gridTemplate }}>
          <div role="columnheader" className="mhead mhead-check">
            <input
              type="checkbox"
              aria-label="全选当前结果"
              title={allInBaseSelected ? "取消全选当前命中集合" : "全选当前命中集合"}
              checked={allInBaseSelected}
              ref={(el) => {
                if (el) el.indeterminate = someInBaseSelected && !allInBaseSelected;
              }}
              onChange={toggleSelectAll}
            />
          </div>
          {cols.map((c) => (
            <div
              key={c.id}
              role="columnheader"
              aria-sort={sort?.column === c.id ? (sort.desc ? "descending" : "ascending") : "none"}
              className={"mhead col-" + c.id}
            >
              <button
                type="button"
                className={"mhead-btn" + (sort?.column === c.id ? " active" : "")}
                title={c.label + "：点击排序（升序 → 降序 → 取消）"}
                onClick={() => clickSort(c.id)}
              >
                <span className="mhead-text">{c.label}</span>
                {sort?.column === c.id && (
                  <span className="sort-arrow" aria-hidden="true">
                    {sort.desc ? "▼" : "▲"}
                  </span>
                )}
              </button>
              <span
                className="col-resizer"
                role="separator"
                aria-orientation="vertical"
                aria-label={"调整 " + c.label + " 列宽"}
                title="拖动调整列宽"
                onPointerDown={(e) => startColResize(e, c.id)}
                onPointerMove={moveColResize}
                onPointerUp={endColResize}
                onPointerCancel={endColResize}
                onClick={(e) => e.stopPropagation()}
              />
            </div>
          ))}
        </div>
        <div className="msg-body" role="rowgroup" style={{ height: Math.max(0, rowVirtualizer.getTotalSize() - HEADER_HEIGHT_PX) }}>
          {rowVirtualizer.getVirtualItems().map((vi) => {
            const idx = visibleIndices[vi.index];
            const r = rows[idx];
            if (!r) return null;
            const kd = displayPreview(r.key, prefs.keyContentType);
            const vd = displayPreview(r.value, prefs.valueContentType);
            const hd = summarizeHeaders(r.headers);
            const sel = selectedIndex === idx;
            const kTitle = r.key.isNull ? "null（Key 为空）" : r.key.preview.replace(/\s+/g, " ").slice(0, 400) + (r.key.truncated ? " …（超过 2 KiB 预览上限，已截断）" : "");
            const vTitle = r.value.isNull ? "null（墓碑消息）" : r.value.preview.replace(/\s+/g, " ").slice(0, 400) + (r.value.truncated ? " …（超过 2 KiB 预览上限，已截断）" : "");
            return (
              <div
                key={vi.key}
                role="row"
                className={"msg-row" + (sel ? " selected" : "")}
                style={{ gridTemplateColumns: gridTemplate, height: ROW_HEIGHT_PX, transform: "translateY(" + (vi.start - HEADER_HEIGHT_PX) + "px)" }}
                tabIndex={0}
                aria-selected={sel}
                onClick={() => void selectRow(idx)}
                onKeyDown={(e) => {
                  if (e.target !== e.currentTarget) return;
                  if (e.key === "Enter" || e.key === " ") {
                    e.preventDefault();
                    void selectRow(idx);
                  }
                }}
              >
                <div role="cell" className="mcell mcell-check">
                  <input
                    type="checkbox"
                    aria-label={"选择 " + r.partition + "-" + r.offset}
                    checked={selectedSet.has(idx)}
                    onClick={(e) => e.stopPropagation()}
                    onChange={() => toggleSelect(idx)}
                  />
                </div>
                {!isPartition && (
                  <div role="cell" className="mcell col-p mono">
                    {r.partition}
                  </div>
                )}
                <div role="cell" className="mcell col-o mono">
                  {r.offset}
                </div>
                <div role="cell" className={"mcell col-k mono" + (kd.isNull ? " nullcell" : "")}>
                  <span className={"cell-ell" + (kd.trunc ? " trunc" : "")} title={kTitle}>
                    {kd.isNull ? <i>null</i> : kd.text}
                  </span>
                </div>
                <div role="cell" className={"mcell col-v mono" + (vd.isNull ? " nullcell" : "")}>
                  <span className={"cell-ell" + (vd.trunc ? " trunc" : "")} title={vTitle}>
                    {vd.isNull ? <i>null</i> : vd.text}
                  </span>
                </div>
                <div role="cell" className="mcell col-t mono">
                  {fmtTs(r.timestampMs, tsFormat)}
                </div>
                <div role="cell" className="mcell col-h">
                  <span className="cell-ell" title={hd.title}>
                    {hd.text}
                  </span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    );
  }

  function viewer(o: {
    scope: "key" | "value" | "header";
    label: string;
    state: DetailFieldState;
    isNull: boolean;
    nullHint: string;
  }): ReactNode {
    const { state, scope } = o;
    const caps = state.rendered?.capabilities ?? { json: false, xml: false };
    const r = state.rendered;
    const body = state.loading ? (
      <div className="viewer-loading">
        <Icon name="refresh" className="spin" /> 正在渲染…
      </div>
    ) : o.isNull ? (
      <div className="viewer-null">
        <i>null</i>
        <span className="muted">{o.nullHint}</span>
      </div>
    ) : r ? (
      <>
        {r.unavailableReason && (
          <div className="viewer-note">
            <Icon name="warning" /> {r.unavailableReason}
          </div>
        )}
        {r.truncated && (
          <div className="banner warn sm">
            <Icon name="warning" /> 内容大小 {fmtBytes(r.totalBytes)}，超过单条显示上限 {limitMiB} MiB，已截断显示（设置中可调至 16 MiB）
            {scope === "value" && (
              <button type="button" className="btn sm" onClick={() => openSaveDialog(scope)}>
                <Icon name="save" /> 保存原始字节
              </button>
            )}
          </div>
        )}
        {r.content === "" ? (
          <div className="viewer-null">
            <span className="muted">（空字节串，0 字节）</span>
          </div>
        ) : (
          <pre className="viewer-pre">{r.content}</pre>
        )}
      </>
    ) : (
      <div className="viewer-loading">—</div>
    );
    return (
      <>
        <div className="viewer-head">
          <span className="viewer-label">{o.label}</span>
          <span className="seg" role="group" aria-label={o.label + " 显示格式"}>
            {RENDER_FORMATS.map(([fmt, lb]) => {
              const disabled = state.loading || (fmt === "json" && !caps.json) || (fmt === "xml" && !caps.xml);
              const tip = disabled && !state.loading ? "内容不是合法 " + fmt.toUpperCase() + "，不可美化" : "切换到 " + lb + " 显示";
              return (
                <button
                  key={fmt}
                  type="button"
                  className={"seg-btn" + (state.format === fmt && !state.loading ? " active" : "")}
                  disabled={disabled}
                  title={tip}
                  onClick={() => void (scope === "header" ? setHeaderFormat(fmt) : setFormat(scope, fmt))}
                >
                  {lb}
                </button>
              );
            })}
          </span>
          <span className="viewer-actions">
            <button type="button" className="btn sm" disabled={o.isNull || state.loading || !r} onClick={() => void copyViewer(scope, o.label)} title="复制当前显示格式的文本">
              <Icon name="copy" /> 复制
            </button>
            <button type="button" className="btn sm" disabled={o.isNull || state.loading || !r} onClick={() => openSaveDialog(scope)}>
              <Icon name="save" /> 保存{scope === "header" ? " Header" : " " + o.label}
            </button>
          </span>
        </div>
        <div className="viewer-body">{body}</div>
      </>
    );
  }

  // OPT-04 复制：当前显示格式文本；超过显示上限时按 16 MiB 上限重取，尽量完整复制
  async function copyViewer(scope: "key" | "value" | "header", label: string): Promise<void> {
    const d = detail;
    const dsId = datasetIdRef.current;
    if (!d || d.loading || !dsId) return;
    const state = scope === "header" ? d.header : d[scope];
    const r = state.rendered;
    if (!r) return;
    try {
      let content = r.content;
      let truncated = r.truncated;
      if (truncated) {
        const field: FieldRef = scope === "header" ? { kind: "header", index: d.headerIndex ?? 0 } : { kind: scope };
        const full = await ipc.messageRender({
          dataset_id: dsId,
          index: d.index,
          field,
          format: state.format,
          limit_bytes: 16 * 1024 * 1024,
        });
        content = full.content;
        truncated = full.truncated;
      }
      await writeClipboard(content);
      appStore.toast(
        "已复制 " + label + "（" + state.format.toUpperCase() + "，" + content.length + " 字符）" + (truncated ? "；内容超过 16 MiB 上限，仅复制已显示部分" : ""),
        truncated ? "warn" : "success",
      );
    } catch (e) {
      appStore.toast("复制失败：" + toKmError(e).message, "error");
    }
  }

  const savingRef = useRef(false);
  async function openSaveDialog(scope: "key" | "value" | "header"): Promise<void> {
    const d = detail;
    const dsId = datasetIdRef.current;
    if (!d || d.loading || !dsId || savingRef.current) return;
    const row = rows[d.index];
    if (!row) return;
    let field: FieldRef;
    let label: string;
    let fname: string;
    if (scope === "key") {
      field = { kind: "key" };
      label = "Key";
      fname = topic + "-" + row.partition + "-" + row.offset + "-key.bin";
    } else if (scope === "value") {
      field = { kind: "value" };
      label = "Value";
      fname = topic + "-" + row.partition + "-" + row.offset + "-value.bin";
    } else {
      if (d.headerIndex == null) return;
      const h = row.headers[d.headerIndex];
      field = { kind: "header", index: d.headerIndex };
      label = "Header「" + (h ? h.key : "") + "」";
      fname = topic + "-" + row.partition + "-" + row.offset + "-header-" + d.headerIndex + ".bin";
    }
    // message_save 的 path 必须为绝对路径：默认落到应用数据目录，原生保存对话框内可改选任意可写位置
    const baseDir = appStore.state.info?.configDir ?? "";
    const sep = baseDir.includes("\\") ? "\\" : "/";
    const defaultPath = baseDir ? baseDir.replace(/[\\/]+$/, "") + sep + fname : fname;
    savingRef.current = true;
    try {
      const path = await pickSaveFile({
        title: "保存原始字节 — " + label,
        defaultPath,
        filters: [
          { name: "二进制文件 (*.bin)", extensions: ["bin"] },
          { name: "所有文件", extensions: ["*"] },
        ],
      });
      if (!path) return; // 取消：不写入、不改状态
      const res = await ipc.messageSave({ dataset_id: dsId, index: d.index, field, path });
      appStore.toast("已保存原始字节 " + fmtBytes(res.bytesWritten) + "（" + fmtInt(res.bytesWritten) + " 字节）→ " + res.path, "success");
    } catch (e) {
      appStore.toast("保存失败：" + toKmError(e).message, "error");
    } finally {
      savingRef.current = false;
    }
  }

  function detailPanel(): ReactNode {
    if (selectedIndex == null || !rows[selectedIndex]) {
      return (
        <div className="detail-empty">
          <Icon name="topic" />
          <span>选择一条消息查看详情：元数据、Key / Value 查看器（Text / Hex / JSON / XML）与 Headers</span>
        </div>
      );
    }
    const row = rows[selectedIndex];
    const d = detail && detail.index === selectedIndex ? detail : null;
    if (!d || d.loading) {
      return (
        <>
          <div className="detail-meta">
            <span className="detail-title">消息详情</span>
            <span className="meta-item">
              Partition <b>{row.partition}</b>
            </span>
            <span className="meta-item">
              Offset <b className="mono">{row.offset}</b>
            </span>
            <span className="meta-item">
              {tsTypeLabel(row.timestampType)} <span className="mono">{fmtTs(row.timestampMs, tsFormat)}</span>
            </span>
            <span className="meta-item">Key {row.key.isNull ? "null" : fmtBytes(row.key.length)}</span>
            <span className="meta-item">Value {row.value.isNull ? "null" : fmtBytes(row.value.length)}</span>
            <span className="meta-item">Headers {row.headers.length}</span>
          </div>
          <div className="detail-loading">
            <Icon name="refresh" className="spin" /> 正在渲染字段（message_render）…
          </div>
        </>
      );
    }
    let headerViewer: ReactNode = null;
    if (d.headerIndex != null && row.headers[d.headerIndex]) {
      const h = row.headers[d.headerIndex];
      headerViewer = (
        <div className="header-viewer">
          {viewer({ scope: "header", label: "Header「" + h.key + "」", state: d.header, isNull: h.value.isNull, nullHint: "该 Header 的值为 null（无字节内容）" })}
        </div>
      );
    }
    return (
      <>
        <div className="detail-meta">
          <span className="detail-title">消息详情</span>
          <span className="meta-item">
            Partition <b>{row.partition}</b>
          </span>
          <span className="meta-item">
            Offset <b className="mono">{row.offset}</b>
          </span>
          <span className="meta-item">
            {tsTypeLabel(row.timestampType)} <span className="mono">{fmtTs(row.timestampMs, tsFormat)}</span>
          </span>
          <span className="meta-item">Key {row.key.isNull ? "null" : d.key.rendered ? fmtBytes(d.key.rendered.totalBytes) : "-"}</span>
          <span className="meta-item">Value {row.value.isNull ? "null" : d.value.rendered ? fmtBytes(d.value.rendered.totalBytes) : "-"}</span>
          <span className="meta-item">Headers {row.headers.length}</span>
        </div>
        <div className="viewer-grid">
          <div className="viewer">{viewer({ scope: "key", label: "Key", state: d.key, isNull: row.key.isNull, nullHint: "空值（key 为 null，无字节内容）" })}</div>
          <div className="viewer">{viewer({ scope: "value", label: "Value", state: d.value, isNull: row.value.isNull, nullHint: "墓碑消息：value 为 null，无字节内容" })}</div>
        </div>
        <div className="headers-sec">
          <div className="headers-head">
            <b>Headers</b>
            <span className="muted">
              （{row.headers.length}）{row.headers.length ? " · 点击 Header 选中后可在下方切换格式 / 保存该 Header 值" : ""}
            </span>
          </div>
          <div className="header-chips">
            {row.headers.length === 0 ? (
              <span className="muted">无 Headers</span>
            ) : (
              row.headers.map((h, i) => (
                <button
                  key={i}
                  type="button"
                  className={"hchip" + (d.headerIndex === i ? " selected" : "")}
                  onClick={() => void toggleHeader(i)}
                >
                  <span className="hk">{h.key}</span>
                  <span className="hsep">:</span>
                  <span className="hv mono">{h.value.isNull ? <i>null</i> : shorten(h.value.preview, 60)}</span>
                </button>
              ))
            )}
          </div>
          {headerViewer}
        </div>
      </>
    );
  }

  const subTitle = isPartition
    ? meta
      ? "Leader " + (meta.leader == null ? "-" : meta.leader) + " · Start " + meta.logStart + " · End " + meta.logEnd + " · 约 " + approxPartitionCount(meta) + " 条 · 连接 " + connName
      : "正在读取分区元数据…"
    : (topicSummary ? topicSummary.partitionCount : partitionsMeta ? partitionsMeta.length : "…") +
      " 分区 · 副本数 " +
      (topicSummary ? topicSummary.replicationFactor : "-") +
      " · 连接 " +
      connName;

  const countLabel = !datasetId
    ? ""
    : filterActive && matched
      ? "命中 " + fmtInt(matched.length) + " / " + fmtInt(rows.length) + " 条"
      : "共 " + fmtInt(rows.length) + " 条";

  const summaryNode = loading ? (
    <span>
      <span className="dot-pulse" /> 正在拉取…
      {jobProgress ? " 已完成 " + jobProgress.done + " / " + jobProgress.total : "（" + limit + " 条/分区，可点击「取消」中止）"}
    </span>
  ) : fetchInfo && datasetId ? (
    <>
      {fetchInfo.count} 条（每分区最多 {fetchInfo.limit} 条）· 耗时 {fetchInfo.elapsedMs} ms · 数据集 <span className="mono">{fetchInfo.datasetId}</span>
      {filterActive && matched ? " · 过滤命中 " + fmtInt(matched.length) + " 条（客户端过滤，不重新请求 Kafka）" : ""}
    </>
  ) : (
    <span className="muted">尚未拉取 — 选择读取位置与条数后点击「拉取」</span>
  );

  return (
    <div className="dv">
      <div className="view-head">
        <div className="view-title-wrap">
          <h1 className="view-title">
            <Icon name={isPartition ? "partition" : "topic"} /> <span className="mono">{isPartition ? topic + " / Partition " + partition : topic}</span>
          </h1>
          <div className="view-sub">{subTitle}</div>
        </div>
        <div className="view-actions">
          <button type="button" className="btn" onClick={() => void doFetch()}>
            <Icon name="refresh" className={loading ? "spin" : undefined} /> 刷新
          </button>
          <button
            type="button"
            className="btn primary"
            onClick={() => appStore.openDialog({ kind: "send", connId, topic, partition: isPartition ? partition : null })}
          >
            <Icon name="send" /> 发送消息{isPartition ? "（分区 " + partition + "）" : ""}
          </button>
        </div>
      </div>

      <div className="card dv-toolbar">
        <div className="dv-row">
          <label className="dv-label" htmlFor="dv-pos">
            读取位置
          </label>
          <select
            className="select"
            id="dv-pos"
            value={position}
            onChange={(e) => {
              setPosition(e.target.value as ReadPos);
              setInputError(null);
            }}
          >
            <option value="oldest">Oldest（最早）</option>
            <option value="newest">Newest（最新）</option>
            <option value="from_offset" disabled={!isPartition}>
              From Offset{isPartition ? "" : "（仅分区级可用）"}
            </option>
            <option value="from_timestamp">From Timestamp</option>
            <option value="to_timestamp">To Timestamp</option>
          </select>
          {position === "from_offset" && (
            <span className="dv-inline">
              <label className="dv-label" htmlFor="dv-offset">
                Offset（含）
              </label>
              <input
                className="input mono"
                id="dv-offset"
                type="text"
                inputMode="numeric"
                style={{ width: 110 }}
                value={offsetText}
                placeholder="如 1005"
                onChange={(e) => {
                  setOffsetText(e.target.value);
                  setInputError(null);
                }}
              />
            </span>
          )}
          {(position === "from_timestamp" || position === "to_timestamp") && (
            <span className="dv-inline">
              <label className="dv-label" htmlFor="dv-ts">
                时间（本地时区）
              </label>
              <input
                className="input"
                id="dv-ts"
                type="datetime-local"
                step={1}
                value={tsValue}
                onChange={(e) => {
                  setTsValue(e.target.value);
                  setInputError(null);
                }}
              />
            </span>
          )}
          <label className="dv-label" htmlFor="dv-limit">
            条数
          </label>
          <input
            className="input"
            id="dv-limit"
            type="number"
            min={1}
            max={1000}
            style={{ width: 88 }}
            value={limit}
            onChange={(e) => {
              setLimit(e.target.value);
              setInputError(null);
            }}
          />
          <span className="dv-hint">每分区最多 N 条（1–1000）</span>
          <span className="dv-spacer" />
          <button type="button" className="btn primary" disabled={loading} onClick={() => void doFetch()}>
            <Icon name={loading ? "refresh" : "play"} className={loading ? "spin" : undefined} /> {loading ? "拉取中…" : "拉取"}
          </button>
          <button type="button" className="btn" disabled={!loading} onClick={cancelFetch}>
            <Icon name="stop" /> 取消
          </button>
          <button
            type="button"
            className="btn"
            disabled={!datasetId || rows.length === 0 || (selectedCount === 0 && baseIndices.length === 0)}
            onClick={openExportDialog}
            title={selectedCount > 0 ? "导出已勾选的 " + selectedCount + " 条（含不在当前过滤结果的已选行）" : "未勾选时导出当前命中集合全部"}
          >
            <Icon name="save" /> 导出所选{selectedCount > 0 ? "（" + selectedCount + "）" : "（全部）"}
          </button>
        </div>
        {inputError && <div className="dv-error">{inputError}</div>}

        <div className="dv-row dv-filter-row">
          <span className="dv-label">过滤字段</span>
          <span className="chk-group">
            {FIELD_DEFS.map(([f, lb]) => (
              <label key={f} className="chk">
                <input
                  type="checkbox"
                  checked={filterFields.includes(f)}
                  onChange={(e) => {
                    setFilterFields((prev) => {
                      const set = new Set(prev);
                      if (e.target.checked) set.add(f);
                      else set.delete(f);
                      return FIELD_DEFS.map((d) => d[0]).filter((x) => set.has(x));
                    });
                  }}
                />{" "}
                {lb}
              </label>
            ))}
          </span>
          <span className="radio-group">
            <label className="chk">
              <input type="radio" name="dv-mode" checked={filterMode === "substring"} onChange={() => setFilterMode("substring")} /> 子串
            </label>
            <label className="chk">
              <input type="radio" name="dv-mode" checked={filterMode === "regex"} onChange={() => setFilterMode("regex")} /> 正则
            </label>
          </span>
          <input
            className={"input grow" + (filterError ? " invalid" : "")}
            type="text"
            placeholder="过滤已加载消息（不区分大小写子串 / 正则；按自动模式文本匹配）"
            value={filterQuery}
            onChange={(e) => setFilterQuery(e.target.value)}
            aria-label="过滤关键字"
            data-focus-filter
          />
          <span className="dv-count">{countLabel}</span>
          {selectedCount > 0 && (
            <span className="dv-count dv-selcount">
              已选 {selectedCount} 条
              {hiddenSelectedCount > 0 ? "（含 " + hiddenSelectedCount + " 条不在当前过滤结果）" : ""}
              <button type="button" className="link-btn" onClick={() => setSelectedSet(new Set())}>
                清除
              </button>
            </span>
          )}
          <button
            type="button"
            className="btn sm"
            onClick={() => {
              setFilterQuery("");
              setMatched(null);
              setFilterActive(false);
              setFilterError(null);
            }}
          >
            清除
          </button>
        </div>
        {filterError && (
          <div className="dv-error">
            <Icon name="warning" /> {filterError.message} · 过滤未应用，列表保持上次有效结果
            {filterError.hint ? "（" + filterError.hint + "）" : ""}
          </div>
        )}
        <div className="dv-hintline">
          {summaryNode}
          {sortPending && <span className="muted"> · 排序中…</span>}
        </div>
      </div>

      {(loading || stale || cancelled || fetchError || memoryHit) && (
        <div className="dv-banners">
          {loading && (
            <div className="banner info">
              <span className="dot-pulse" /> 正在拉取消息…（每分区最多 {limit} 条，可点击「取消」中止）{" "}
              {jobProgress && (
                <span>
                  已完成 {jobProgress.done} / {jobProgress.total}
                </span>
              )}
            </div>
          )}
          {stale && (
            <div className="banner info">
              <Icon name="info" /> 该 Topic 有新发送的消息。发送完成后不自动刷新列表，点击「拉取」或「刷新」查看。
              <button type="button" className="link-btn" onClick={() => void doFetch()}>
                重新拉取
              </button>
            </div>
          )}
          {cancelled && (
            <div className="banner info">
              <Icon name="stop" /> 已取消拉取：丢弃本次未完成结果，已保留上一次成功加载的结果。
            </div>
          )}
          {fetchError && (
            <div className="banner error">
              <div className="banner-main">
                <Icon name="warning" /> <b>拉取失败：{fetchError.message}</b>
                {fetchError.hint && <div className="banner-sub">建议：{fetchError.hint}</div>}
                {fetchError.raw && <div className="banner-sub mono">原始错误：{fetchError.raw}</div>}
              </div>
              <div className="banner-actions">
                {fetchError.retryable !== false && (
                  <button type="button" className="btn sm" onClick={() => void doFetch()}>
                    <Icon name="refresh" /> 重试
                  </button>
                )}
              </div>
            </div>
          )}
          {memoryHit && (
            <div className="banner warn sm">
              <Icon name="warning" /> 已触及每数据集 64 MiB 内存预算，结果可能不完整；请调小条数或缩小读取范围。
            </div>
          )}
        </div>
      )}

      {datasetId && notices.length > 0 && (
        <div className="dv-notice-bar">
          <div className="dv-notice-info">
            <button
              type="button"
              className="info-btn"
              aria-label={"查看拉取提示（" + notices.length + " 条）"}
              aria-describedby="dv-notice-tip"
            >
              <Icon name="info" />
              {notices.length > 1 && <span className="info-btn-count">{notices.length}</span>}
            </button>
            <div className="info-tip" id="dv-notice-tip" role="tooltip">
              {notices.map((n, i) => (
                <div key={i} className="info-tip-line">
                  {n.message}
                </div>
              ))}
            </div>
          </div>
        </div>
      )}

      <div className={"dv-split" + (splitResizing ? " resizing" : "")} ref={splitRef}>
        <div className={"card dv-list" + (colResizing ? " col-resizing" : "")} ref={listRef} style={{ flex: (1 - detailRatio) * 100 + " 1 0" }}>
          {listBody}
        </div>
        <div
          className="dv-splitter"
          role="separator"
          aria-orientation="horizontal"
          aria-valuemin={10}
          aria-valuemax={90}
          aria-valuenow={Math.round(detailRatio * 100)}
          aria-label="调整消息列表与详情面板高度（双击复位）"
          title="拖动调整详情面板高度（双击复位）"
          onPointerDown={onSplitterDown}
          onPointerMove={onSplitterMove}
          onPointerUp={onSplitterEnd}
          onPointerCancel={onSplitterEnd}
          onDoubleClick={resetDetailRatio}
        />
        <div className="card dv-detail" style={{ flex: detailRatio * 100 + " 1 0" }}>
          {detailPanel()}
        </div>
      </div>
    </div>
  );
}
