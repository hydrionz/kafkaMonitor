/*
 * Kafka Monitor 交互原型 · Mock IPC 层
 * 命令名、入参/返回形状与错误模型对齐 02 §7（Tauri IPC 契约的 §7.2 KmError / §7.3 命令清单 / §7.4 DTO）。
 * 一个命令 = 一个返回 Promise 的函数；失败以 KmError 形状 reject。
 * 后续可直接用 ipc/client.ts 的 invoke 替换本文件的同名函数。
 */
(function () {
  'use strict';

  const MD = window.KmMockData;
  const db = MD.initialDb();
  const enc = (s) => new TextEncoder().encode(s);
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const clone = (o) => JSON.parse(JSON.stringify(o));
  const tdFatal = new TextDecoder('utf-8', { fatal: true });
  const tdLossy = new TextDecoder('utf-8');

  function kmErr(code, message, extra) {
    const e = { code, message, retryable: false };
    if (extra) Object.assign(e, extra);
    return e;
  }

  function nowMs() { return Date.now(); }
  function nowIso() { return new Date().toISOString(); }
  function fmtLocal(ms) {
    const d = new Date(ms);
    const p = (n, w) => String(n).padStart(w || 2, '0');
    return d.getFullYear() + '-' + p(d.getMonth() + 1) + '-' + p(d.getDate()) + ' ' + p(d.getHours()) + ':' + p(d.getMinutes()) + ':' + p(d.getSeconds());
  }

  // ---------------------------------------------------------------------------
  // 基础：字节 / 文本 / Hex / JSON / XML 渲染工具（对应 km-codec 管线）
  // ---------------------------------------------------------------------------
  function autoText(bytes) {
    if (!bytes || bytes.length === 0) return '';
    try {
      const s = tdFatal.decode(bytes);
      for (const ch of s) {
        const c = ch.codePointAt(0);
        if (c === 9 || c === 10 || c === 13) continue;
        if (c < 0x20 || c === 0x7f) return null;
        if (c >= 0x80 && c <= 0x9f) return null;
      }
      return s;
    } catch (e) {
      return null;
    }
  }
  function hexStr(bytes, maxBytes) {
    const n = maxBytes == null ? bytes.length : Math.min(bytes.length, maxBytes);
    const arr = [];
    for (let i = 0; i < n; i++) arr.push(bytes[i].toString(16).padStart(2, '0').toUpperCase());
    return arr.join(' ');
  }
  function hexDump(bytes, maxBytes) {
    const n = Math.min(bytes.length, maxBytes == null ? bytes.length : maxBytes);
    let out = '';
    for (let off = 0; off < n; off += 16) {
      const row = bytes.subarray(off, Math.min(off + 16, n));
      const hex = Array.from(row, (b) => b.toString(16).padStart(2, '0').toUpperCase()).join(' ').padEnd(47, ' ');
      let ascii = '';
      for (const b of row) ascii += b >= 0x20 && b <= 0x7e ? String.fromCharCode(b) : '.';
      out += off.toString(16).toUpperCase().padStart(8, '0') + '  ' + hex + '  |' + ascii + '|\n';
    }
    return out.replace(/\n$/, '');
  }
  function tryJsonValue(text) {
    if (text == null) return null;
    const t = text.trim();
    if (!t || (t[0] !== '{' && t[0] !== '[')) return null;
    try {
      const v = JSON.parse(t);
      return v !== null && typeof v === 'object' ? v : null;
    } catch (e) {
      return null;
    }
  }
  function parseXml(text) {
    if (text == null) return null;
    const t = text.trim();
    if (!t.startsWith('<')) return null;
    try {
      const doc = new DOMParser().parseFromString(t, 'application/xml');
      if (doc.getElementsByTagName('parsererror').length) return null;
      return doc;
    } catch (e) {
      return null;
    }
  }
  function prettyXmlNode(node, depth) {
    const pad = '  '.repeat(depth);
    if (node.nodeType === 3) {
      const t = node.nodeValue.trim();
      return t ? pad + t : '';
    }
    if (node.nodeType === 8) return pad + '<!--' + node.nodeValue + '-->';
    if (node.nodeType !== 1) return '';
    let out = pad + '<' + node.nodeName;
    for (const a of Array.from(node.attributes)) out += ' ' + a.name + '="' + a.value + '"';
    const kids = Array.from(node.childNodes).filter((n) => !(n.nodeType === 3 && !n.nodeValue.trim()));
    if (!kids.length) return out + '/>';
    if (kids.length === 1 && kids[0].nodeType === 3) return out + '>' + kids[0].nodeValue.trim() + '</' + node.nodeName + '>';
    out += '>\n';
    const inner = kids.map((k) => prettyXmlNode(k, depth + 1)).filter(Boolean).join('\n');
    return out + '\n' + inner + '\n' + pad + '</' + node.nodeName + '>';
  }
  function prettyXml(text) {
    const doc = parseXml(text);
    if (!doc) return null;
    return prettyXmlNode(doc.documentElement, 0);
  }
  function bytesFilterText(bytes) {
    if (bytes === null || bytes === undefined) return null;
    const t = autoText(bytes);
    return t !== null ? t : hexStr(bytes);
  }

  // ---------------------------------------------------------------------------
  // 数据集（模拟后端 Dataset 缓冲区；前端只拿 2 KiB 预览行）
  // ---------------------------------------------------------------------------
  const PREVIEW_BYTES = 2048;
  let dsSeq = 0;
  const datasets = new Map();
  const pendingFetches = new Map();
  const jobs = new Map();
  let jobSeq = 0;
  let connSeq = 100;

  function fieldPreview(bytes) {
    if (bytes === null) {
      return { isNull: true, length: 0, mode: 'text', preview: 'null', truncated: false };
    }
    const text = autoText(bytes);
    if (text !== null) {
      const truncated = bytes.length > PREVIEW_BYTES;
      const preview = truncated ? text.slice(0, PREVIEW_BYTES) + '…' : text;
      return { isNull: false, length: bytes.length, mode: 'text', preview, truncated };
    }
    const truncated = bytes.length > PREVIEW_BYTES;
    const sub = truncated ? bytes.subarray(0, PREVIEW_BYTES) : bytes;
    return {
      isNull: false, length: bytes.length, mode: 'hex',
      preview: hexStr(sub) + (truncated ? ' …' : ''), truncated,
    };
  }

  function makeRow(rec, index) {
    return {
      index,
      partition: rec.partition,
      offset: String(rec.offset),
      timestampMs: rec.timestampMs,
      timestampType: rec.timestampType,
      key: fieldPreview(rec.key),
      value: fieldPreview(rec.value),
      headers: rec.headers.map((h) => ({ key: h.key, value: fieldPreview(h.value) })),
    };
  }

  // ---------------------------------------------------------------------------
  // 查询辅助
  // ---------------------------------------------------------------------------
  function connById(id) { return db.connections.find((c) => c.id === id); }
  function clusterOf(connId) { return db.clusters[connId]; }
  function topicOf(cluster, name) { return cluster ? cluster.topics.find((t) => t.summary.name === name) : null; }
  function requireTopic(connId, topicName) {
    const cluster = clusterOf(connId);
    if (!cluster) return { err: kmErr('broker_unavailable', '连接未建立或已断开', { hint: '请重新连接集群后重试', retryable: true }) };
    const topic = topicOf(cluster, topicName);
    if (!topic) return { err: kmErr('topic_not_found', 'Topic「' + topicName + '」不存在或已被删除', { hint: '请刷新 Topic 列表后重试（EX-08）' }) };
    return { cluster, topic };
  }

  // ---------------------------------------------------------------------------
  // DTO 映射：连接 / 主题 / 消费组
  // ---------------------------------------------------------------------------
  function connDetail(d) { return clone(d); }
  function connectionSummary(d) {
    const sec = db.secrets[d.id] || {};
    return {
      id: d.id, name: d.name, bootstrapServers: d.bootstrapServers, securityProtocol: d.securityProtocol,
      hasSaslPassword: !!sec.saslPassword, hasSslKeyPassword: !!sec.sslKeyPassword,
      updatedAt: d.updatedAt,
    };
  }

  function topicsListSorted(cluster) {
    const arr = cluster.topics.map((t) => clone(t.summary));
    arr.sort((a, b) => {
      if (a.internal !== b.internal) return a.internal ? 1 : -1;
      return a.name.localeCompare(b.name);
    });
    return arr;
  }

  function groupSummaryOf(cluster, g) {
    let total = 0n;
    let noCommit = 0;
    g.offsets.forEach((o) => {
      const t = topicOf(cluster, o.topic);
      if (!t) return;
      const p = t.partitions[o.partition];
      if (!p) return;
      if (o.committed === null || o.committed === undefined) { noCommit += 1; return; }
      const c = BigInt(o.committed);
      if (c < BigInt(p.logStart) || c > BigInt(p.logEnd)) return;
      total += BigInt(p.logEnd) - c;
    });
    return {
      groupId: g.groupId, state: g.state, protocolType: g.protocolType,
      memberCount: g.members.length, totalLag: total.toString(), lagKnown: true,
      partitionsWithoutCommit: noCommit,
    };
  }

  function buildGroupDetail(cluster, g) {
    const offsets = g.offsets.map((o) => {
      const t = topicOf(cluster, o.topic);
      const p = t && t.partitions[o.partition];
      if (!p) {
        return { topic: o.topic, partition: o.partition, committedOffset: o.committed == null ? null : String(o.committed), logStart: '0', logEnd: '0', lag: null, status: 'no_commit' };
      }
      const ls = BigInt(p.logStart);
      const le = BigInt(p.logEnd);
      let status = 'ok';
      let lag = null;
      if (o.committed === null || o.committed === undefined) status = 'no_commit';
      else {
        const c = BigInt(o.committed);
        if (c < ls) status = 'expired';
        else if (c > le) status = 'anomaly';
        else { status = 'ok'; lag = (le - c).toString(); }
      }
      return {
        topic: o.topic, partition: o.partition,
        committedOffset: o.committed == null ? null : String(o.committed),
        logStart: p.logStart, logEnd: p.logEnd, lag, status,
      };
    });
    return { summary: groupSummaryOf(cluster, g), offsets, members: clone(g.members), notices: clone(g.notices) };
  }

  // ---------------------------------------------------------------------------
  // 消息拉取（messages_fetch / messages_cancel / dataset_release）
  // ---------------------------------------------------------------------------
  function validateFetchReq(req) {
    if (!req || !req.job_id) return kmErr('invalid_input', '缺少 job_id');
    if (!Number.isInteger(req.maxPerPartition) || req.maxPerPartition < 1 || req.maxPerPartition > 1000) {
      return kmErr('invalid_input', '拉取条数必须为 1–1000 的整数', { field: 'maxPerPartition' });
    }
    const st = req.start || {};
    if (st.kind === 'from_offset') {
      if (req.partition === null || req.partition === undefined) return kmErr('invalid_input', 'From Offset 仅在分区级可用');
      if (!/^\d+$/.test(String(st.offset))) return kmErr('invalid_input', 'Offset 必须为非负整数', { field: 'offset' });
    } else if (st.kind === 'from_timestamp' || st.kind === 'to_timestamp') {
      if (!Number.isFinite(st.timestampMs)) return kmErr('invalid_input', '时间戳无效', { field: 'timestamp' });
    } else if (st.kind !== 'oldest' && st.kind !== 'newest') {
      return kmErr('invalid_input', '读取位置无效');
    }
    return null;
  }

  function computeFetch(req) {
    const found = requireTopic(req.connection_id, req.topic);
    if (found.err) throw found.err;
    const topic = found.topic;
    const N = req.maxPerPartition;
    const single = req.partition !== null && req.partition !== undefined;
    if (single && !topic.partitions[req.partition]) throw kmErr('invalid_input', '分区号无效');
    const partIds = single ? [req.partition] : topic.partitions.map((p) => p.partition);
    if (!single && partIds.length * N > 10000) {
      throw kmErr('too_many_messages_requested', '分区数 × 条数 = ' + (partIds.length * N) + '，超过 10,000 上限', { hint: '请调小条数（当前分区数 ' + partIds.length + '）' });
    }
    const notices = [];
    const collected = [];
    const kind = req.start.kind;
    partIds.forEach((p) => {
      const meta = topic.partitions[p];
      const recs = topic.records[p] || [];
      const ls = BigInt(meta.logStart);
      const le = BigInt(meta.logEnd);
      let pick = [];
      if (kind === 'oldest') {
        if (le === ls) notices.push({ code: 'EMPTY_PARTITION', message: '分区 ' + p + ' 当前为空（logStart = logEnd = ' + ls + '）' });
        pick = recs.slice(0, N);
      } else if (kind === 'newest') {
        if (le === ls) notices.push({ code: 'EMPTY_PARTITION', message: '分区 ' + p + ' 当前为空（logStart = logEnd = ' + ls + '）' });
        pick = recs.slice(-N);
      } else if (kind === 'from_offset') {
        const off = BigInt(req.start.offset);
        let eff = off;
        if (le === ls) notices.push({ code: 'EMPTY_PARTITION', message: '分区 ' + p + ' 当前为空（logStart = logEnd = ' + ls + '）' });
        if (off < ls) {
          eff = ls;
          notices.push({ code: 'OFFSET_CLAMPED', message: '请求的 offset ' + off + ' 小于分区 ' + p + ' 起始 offset ' + ls + '，已自动从 ' + ls + ' 开始（EX-09）' });
        } else if (off >= le) {
          notices.push({ code: 'OFFSET_OUT_OF_RANGE', message: '分区 ' + p + ' 当前 offset 范围 [' + ls + ', ' + le + ')，请求的 offset ' + off + ' 无消息（EX-09）' });
        }
        pick = recs.filter((r) => BigInt(r.offset) >= eff).slice(0, N);
      } else if (kind === 'from_timestamp') {
        const ts = req.start.timestampMs;
        pick = recs.filter((r) => r.timestampMs >= ts).slice(0, N);
        if (!pick.length) notices.push({ code: 'NO_MESSAGES_AFTER', message: '该时间之后没有消息（' + fmtLocal(ts) + ' 起，EX-10）' });
      } else if (kind === 'to_timestamp') {
        const ts = req.start.timestampMs;
        pick = recs.filter((r) => r.timestampMs < ts).slice(-N);
        if (!pick.length) notices.push({ code: 'NO_MESSAGES_BEFORE', message: '该时间之前没有消息（截止 ' + fmtLocal(ts) + '，不含，EX-10）' });
      }
      pick.forEach((r) => collected.push(r));
    });

    if (single) {
      collected.sort((a, b) => a.offset - b.offset);
    } else {
      collected.sort((a, b) => (a.timestampMs - b.timestampMs) || (a.partition - b.partition) || (a.offset - b.offset));
    }

    const datasetId = 'ds-' + (++dsSeq);
    const dataset = { id: datasetId, connection_id: req.connection_id, topic: req.topic, partition: single ? req.partition : null, records: collected };
    datasets.set(datasetId, dataset);
    const rows = collected.map((rec, i) => makeRow(rec, i));
    // 「实际返回 M 条（每分区最多 N 条）」由前端 summary 行统一展示（BR-M05），此处不重复产出 notice
    return { datasetId, rows, requestedPerPartition: N, memoryBudgetHit: false, notices };
  }

  function messages_fetch(req) {
    const bad = validateFetchReq(req);
    if (bad) return Promise.reject(bad);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pendingFetches.delete(req.job_id);
        try {
          resolve(computeFetch(req));
        } catch (e) {
          reject(e);
        }
      }, 520);
      pendingFetches.set(req.job_id, { timer, reject });
    });
  }

  function messages_cancel(jobId) {
    const p = pendingFetches.get(jobId);
    if (!p) return Promise.resolve();
    clearTimeout(p.timer);
    pendingFetches.delete(jobId);
    p.reject(kmErr('cancelled', '已取消拉取', { hint: '已保留上一次成功加载的结果（BR-M10）', retryable: true }));
    return Promise.resolve();
  }

  function dataset_release(datasetId) {
    datasets.delete(datasetId);
    return Promise.resolve();
  }

  function datasetRecord(datasetId, index) {
    const ds = datasets.get(datasetId);
    if (!ds) return { err: kmErr('invalid_input', '数据集已释放，请重新拉取消息', { hint: '点击「拉取」重新加载' }) };
    const rec = ds.records[index];
    if (!rec) return { err: kmErr('invalid_input', '消息索引无效') };
    return { ds, rec };
  }

  function fieldBytes(rec, field) {
    if (!field) return null;
    if (field.kind === 'key') return rec.key;
    if (field.kind === 'value') return rec.value;
    if (field.kind === 'header') {
      const h = rec.headers[field.index];
      return h ? h.value : null;
    }
    return null;
  }

  // message_render({ dataset_id, index, field, format, limit_bytes? }) → RenderedField
  function message_render(req) {
    const found = datasetRecord(req.dataset_id, req.index);
    if (found.err) return Promise.reject(found.err);
    const rec = found.rec;
    const bytes = fieldBytes(rec, req.field);
    const limit = req.limit_bytes || db.settings.detailRenderLimitBytes;
    const isValue = req.field && req.field.kind === 'value';
    if (bytes === null) {
      return Promise.resolve({
        content: 'null', totalBytes: 0, truncated: false, formatApplied: false,
        unavailableReason: '该字段为 null（墓碑消息 / 空值），没有字节内容',
        capabilities: { json: false, xml: false },
      });
    }
    const totalBytes = isValue && rec.sizeOverrideBytes != null ? rec.sizeOverrideBytes : bytes.length;
    const text = autoText(bytes);
    const jsonOk = text !== null && tryJsonValue(text) !== null;
    const xmlDoc = text !== null ? parseXml(text) : null;
    const caps = { json: jsonOk, xml: !!xmlDoc };
    const format = req.format || 'auto';
    let content = '';
    let formatApplied = true;
    let unavailableReason;

    if (format === 'auto') {
      content = text !== null ? text : hexDump(bytes);
    } else if (format === 'text') {
      if (text !== null) content = text;
      else {
        content = hexDump(bytes); formatApplied = false;
        unavailableReason = '内容不是可打印的 UTF-8 文本，已回退为 Hex 显示（BR-M07）';
      }
    } else if (format === 'hex') {
      content = hexDump(bytes);
    } else if (format === 'json') {
      if (jsonOk) content = JSON.stringify(JSON.parse(text), null, 2);
      else {
        formatApplied = false;
        unavailableReason = '内容不是合法 JSON，无法美化显示（BR-M07）';
        content = text !== null ? text : hexDump(bytes);
      }
    } else if (format === 'xml') {
      if (xmlDoc) content = prettyXmlNode(xmlDoc.documentElement, 0);
      else {
        formatApplied = false;
        unavailableReason = '内容不是合法 XML，无法美化显示（BR-M07）';
        content = text !== null ? text : hexDump(bytes);
      }
    } else {
      return Promise.reject(kmErr('invalid_input', '不支持的渲染格式：' + format));
    }

    const truncated = totalBytes > limit;
    const result = { content, totalBytes, truncated, formatApplied, capabilities: caps };
    if (unavailableReason) result.unavailableReason = unavailableReason;
    return sleep(24).then(() => result);
  }

  // messages_filter({ dataset_id, criteria }) → FilterResult
  function messages_filter(req) {
    const ds = datasets.get(req.dataset_id);
    if (!ds) return Promise.reject(kmErr('invalid_input', '数据集已释放，请重新拉取消息'));
    const criteria = req.criteria || {};
    const fields = criteria.fields || [];
    const q = String(criteria.query || '');
    if (!q || !fields.length) {
      return Promise.resolve({ matchedIndices: ds.records.map((_, i) => i), count: ds.records.length });
    }
    let test;
    if (criteria.mode === 'regex') {
      let re;
      try {
        re = new RegExp(q);
      } catch (e) {
        return Promise.reject(kmErr('invalid_regex', '正则表达式非法：' + e.message, {
          hint: '请修正表达式；原型以 JS RegExp 近似 Rust regex 语法（不支持环视与反向引用，见 02 A3）',
          field: 'query',
        }));
      }
      test = (s) => re.test(s);
    } else {
      const needle = q.toLowerCase();
      test = (s) => s.toLowerCase().includes(needle);
    }
    const matched = [];
    ds.records.forEach((rec, i) => {
      let hit = false;
      for (const f of fields) {
        if (hit) break;
        if (f === 'offset') hit = test(String(rec.offset));
        else if (f === 'key') { const t = bytesFilterText(rec.key); hit = t !== null && test(t); }
        else if (f === 'value') { const t = bytesFilterText(rec.value); hit = t !== null && test(t); }
        else if (f === 'header_key') hit = rec.headers.some((h) => test(h.key));
        else if (f === 'header_value') hit = rec.headers.some((h) => h.value !== null && test(bytesFilterText(h.value)));
      }
      if (hit) matched.push(i);
    });
    return sleep(12).then(() => ({ matchedIndices: matched, count: matched.length }));
  }

  // message_save({ dataset_id, index, field, path }) → SaveResult
  function message_save(req) {
    const found = datasetRecord(req.dataset_id, req.index);
    if (found.err) return Promise.reject(found.err);
    const rec = found.rec;
    const bytes = fieldBytes(rec, req.field);
    if (bytes === null) return Promise.reject(kmErr('format_error', '该字段为 null，没有可保存的原始字节', { hint: '请选择 Key / Value 非 null 的消息' }));
    if (!req.path || !String(req.path).trim()) return Promise.reject(kmErr('invalid_input', '保存路径不能为空', { field: 'path' }));
    const isValue = req.field && req.field.kind === 'value';
    const total = isValue && rec.sizeOverrideBytes != null ? rec.sizeOverrideBytes : bytes.length;
    return sleep(120).then(() => ({ bytesWritten: total, path: req.path }));
  }

  // ---------------------------------------------------------------------------
  // 发送消息（校验 + 模拟失败触发词 + 写回 mock 记录存储）
  // ---------------------------------------------------------------------------
  function parseHexInput(text) {
    const c = String(text == null ? '' : text).replace(/\s+/g, '');
    if (c.length % 2 !== 0) return { ok: false, reason: 'Hex 需偶数位十六进制字符（当前 ' + c.length + ' 位）' };
    if (!/^[0-9a-fA-F]*$/.test(c)) return { ok: false, reason: 'Hex 仅允许 0-9 / a-f 字符（去空白后含非法字符）' };
    return { ok: true, bytes: MD.hexBytes(c) };
  }

  function validateSingle(req) {
    const errors = [];
    const parsed = { key: null, value: null, headers: [] };
    function parse(bin, fieldName, label) {
      if (bin.isNull) return null;
      if (bin.format === 'hex') {
        const r = parseHexInput(bin.text);
        if (!r.ok) { errors.push({ field: fieldName, message: label + '：' + r.reason }); return null; }
        return r.bytes;
      }
      return enc(String(bin.text == null ? '' : bin.text));
    }
    parsed.key = parse(req.key, 'key', 'Key');
    parsed.value = parse(req.value, 'value', 'Value');
    (req.headers || []).forEach((h, i) => {
      const label = 'Header #' + (i + 1);
      if (!h.key || !String(h.key).trim()) errors.push({ field: 'header' + i, message: label + '：Key 不能为空' });
      let vb = null;
      if (!h.value.isNull) {
        if (h.value.format === 'hex') {
          const r = parseHexInput(h.value.text);
          if (!r.ok) errors.push({ field: 'header' + i, message: label + ' 值：' + r.reason });
          else vb = r.bytes;
        } else {
          vb = enc(String(h.value.text == null ? '' : h.value.text));
        }
      }
      parsed.headers.push({ key: String(h.key || ''), value: vb });
    });
    return { ok: errors.length === 0, errors, parsed };
  }

  function validateBatch(req) {
    const out = { ok: false, total: 0, errors: [], parsed: [] };
    const delimiter = String(req.delimiter == null ? '' : req.delimiter);
    if (delimiter.length !== 1) {
      out.errors.push({ lineNo: null, field: 'delimiter', message: '分隔符必须为单个字符' });
      return out;
    }
    const rawLines = String(req.lines == null ? '' : req.lines).split(/\r?\n/);
    const items = [];
    rawLines.forEach((line, i) => {
      if (line.trim() === '') return;
      items.push({ lineNo: i + 1, line });
    });
    out.total = items.length;
    if (!items.length) {
      out.errors.push({ lineNo: null, field: 'lines', message: '请输入至少一行内容（空行会被忽略）' });
      return out;
    }
    if (items.length > 10000) {
      out.errors.push({ lineNo: null, field: 'lines', message: '超过单次上限 10,000 行（当前 ' + items.length + ' 行），请分批发送' });
      return out;
    }
    items.forEach((it) => {
      let keyText = '';
      let valText = '';
      if (req.mode === 'key_value') {
        const idx = it.line.indexOf(delimiter);
        if (idx < 0) {
          out.errors.push({ lineNo: it.lineNo, field: 'line', message: '第 ' + it.lineNo + ' 行：未找到分隔符「' + delimiter + '」（Key+Value 模式需要 key' + delimiter + 'value）' });
          return;
        }
        keyText = it.line.slice(0, idx);
        valText = it.line.slice(idx + delimiter.length);
      } else if (req.mode === 'key_only') {
        keyText = it.line;
      } else {
        valText = it.line;
      }
      let keyBytes = null;
      let valBytes = null;
      let bad = false;
      if (req.keyFormat === 'hex') {
        const r = parseHexInput(keyText);
        if (!r.ok) { out.errors.push({ lineNo: it.lineNo, field: 'key', message: '第 ' + it.lineNo + ' 行 Key：' + r.reason }); bad = true; }
        else keyBytes = r.bytes;
      } else keyBytes = enc(keyText);
      if (req.valueFormat === 'hex') {
        const r = parseHexInput(valText);
        if (!r.ok) { out.errors.push({ lineNo: it.lineNo, field: 'value', message: '第 ' + it.lineNo + ' 行 Value：' + r.reason }); bad = true; }
        else valBytes = r.bytes;
      } else valBytes = enc(valText);
      if (!bad) out.parsed.push({ lineNo: it.lineNo, raw: it.line, keyBytes, valueBytes: valBytes });
    });
    out.ok = out.errors.length === 0;
    if (!out.ok) out.parsed = []; // 任一行失败整体不发送（BR-S03 / EX-14）
    return out;
  }

  function appendRecord(topic, partition, keyBytes, valueBytes, headers, timestampMs) {
    const meta = topic.partitions[partition];
    const off = BigInt(meta.logEnd);
    const rec = {
      partition, offset: Number(off), timestampMs, timestampType: 'create',
      key: keyBytes, value: valueBytes,
      headers: (headers || []).map((h) => ({ key: h.key, value: h.value })),
    };
    topic.records[partition].push(rec);
    meta.logEnd = (off + 1n).toString();
    let add = (keyBytes ? keyBytes.length : 0) + (valueBytes ? valueBytes.length : 0) + rec.headers.reduce((a, h) => a + h.key.length + (h.value ? h.value.length : 0), 0);
    meta.sizeBytes = meta.sizeBytes == null ? add + 512 : meta.sizeBytes + add;
    return off.toString();
  }

  function hashKey(bytes) {
    let h = 0;
    for (let i = 0; i < bytes.length; i++) h = (h * 31 + bytes[i]) >>> 0;
    return h;
  }

  function pickPartition(topic, reqPartition, keyBytes) {
    if (reqPartition !== null && reqPartition !== undefined) return reqPartition;
    if (keyBytes && keyBytes.length) return hashKey(keyBytes) % topic.partitionCountOf;
    const n = topic.partitionCountOf;
    const p = topic.rrCounter % n;
    topic.rrCounter += 1;
    return p;
  }

  function checkPartition(topic, p) {
    if (!Number.isInteger(p) || p < 0 || p >= topic.partitionCountOf) {
      return kmErr('invalid_input', '分区号无效：' + p, { field: 'partition', hint: '请选择 0–' + (topic.partitionCountOf - 1) + ' 之间的分区' });
    }
    return null;
  }

  function prepTopic(t) {
    if (t.partitionCountOf == null) t.partitionCountOf = t.summary.partitionCount;
    return t;
  }

  function decodeLossy(bytes) { return bytes ? tdLossy.decode(bytes) : ''; }

  function message_send(req) {
    const v = validateSingle(req);
    if (!v.ok) {
      const e0 = v.errors[0];
      return Promise.reject(kmErr('format_error', e0.message, { field: e0.field, hint: '请修正后重试；校验失败不会向 Kafka 发送任何消息（EX-14）' }));
    }
    const found = requireTopic(req.connection_id, req.topic);
    if (found.err) return Promise.reject(found.err);
    const topic = prepTopic(found.topic);
    const badP = checkPartition(topic, req.partition == null ? 0 : req.partition);
    if (req.partition != null && badP) return Promise.reject(badP);
    return sleep(180).then(() => {
      const valueText = decodeLossy(v.parsed.value || (req.value.isNull ? null : v.parsed.value));
      if (!req.value.isNull) {
        if (/FAIL/.test(valueText)) {
          return {
            ok: false,
            error: kmErr('authorization_failed', '无权限（authorization failed）', {
              hint: '请检查该账号对 Topic「' + req.topic + '」的 Write 授权后重试', raw: 'TOPIC_AUTHORIZATION_FAILED', retryable: false,
            }),
          };
        }
        if (/TOOLARGE/i.test(valueText) || (v.parsed.value && v.parsed.value.length > 1048576)) {
          return {
            ok: false,
            error: kmErr('message_too_large', '消息超过 Broker 限制（max.message.bytes=1048576）', {
              hint: '请减小消息内容或拆分后重试（EX-16）', raw: 'MSG_SIZE_TOO_LARGE', retryable: false,
            }),
          };
        }
      }
      const p = pickPartition(topic, req.partition, v.parsed.key);
      const ts = nowMs();
      const offset = appendRecord(topic, p, v.parsed.key, v.parsed.value, v.parsed.headers, ts);
      return { ok: true, partition: p, offset, timestampMs: ts };
    });
  }

  function message_send_batch(req, opts) {
    const v = validateBatch(req);
    if (!v.ok) {
      const e0 = v.errors[0];
      return Promise.reject(kmErr('format_error', '批量发送校验未通过：' + e0.message, {
        line_no: e0.lineNo == null ? undefined : e0.lineNo, field: e0.field,
        hint: '任一行校验失败将整体不发送（BR-S03 / EX-14）',
      }));
    }
    const found = requireTopic(req.connection_id, req.topic);
    if (found.err) return Promise.reject(found.err);
    const topic = prepTopic(found.topic);
    if (req.partition != null) {
      const badP = checkPartition(topic, req.partition);
      if (badP) return Promise.reject(badP);
    }
    return new Promise((resolve) => {
      const total = v.parsed.length;
      let steps = 0;
      const totalSteps = 10;
      const onProgress = opts && opts.onProgress;
      const tick = () => {
        steps += 1;
        if (onProgress) onProgress(Math.min(total, Math.round((total * steps) / totalSteps)), total);
        if (steps < totalSteps) { setTimeout(tick, 42); return; }
        const jobId = 'job-' + (++jobSeq);
        const failed = [];
        let succeeded = 0;
        const baseTs = nowMs();
        v.parsed.forEach((item, i) => {
          const tooBig = /TOOLARGE/i.test(item.raw) || (item.valueBytes && item.valueBytes.length + (item.keyBytes ? item.keyBytes.length : 0) > 1048576);
          const transient = /FAIL/.test(item.raw);
          if (tooBig) {
            failed.push({
              lineNo: item.lineNo, item,
              error: kmErr('message_too_large', '消息超过 Broker 限制（max.message.bytes=1048576）', {
                hint: '请减小该行内容或拆分后重试', raw: 'MSG_SIZE_TOO_LARGE', retryable: false, line_no: item.lineNo,
              }),
            });
            return;
          }
          if (transient) {
            failed.push({
              lineNo: item.lineNo, item,
              error: kmErr('send_timeout', '发送超时（30s）：Broker 未确认', {
                hint: '可点击「重试失败项」仅重发失败行（EX-15）', raw: 'REQUEST_TIMED_OUT', retryable: true, line_no: item.lineNo,
              }),
            });
            return;
          }
          const p = pickPartition(topic, req.partition, item.keyBytes);
          appendRecord(topic, p, item.keyBytes, item.valueBytes, [], baseTs + i);
          succeeded += 1;
        });
        jobs.set(jobId, { req, topicName: req.topic, connection_id: req.connection_id, parsed: v.parsed, failed, total });
        resolve({ jobId, total, succeeded, failed: failed.map((f) => ({ lineNo: f.lineNo, error: f.error })) });
      };
      setTimeout(tick, 42);
    });
  }

  function batch_retry(req) {
    const job = jobs.get(req.job_id);
    if (!job) return Promise.reject(kmErr('invalid_input', '批量任务不存在或已关闭，请重新发送'));
    const found = requireTopic(job.connection_id, job.topicName);
    if (found.err) return Promise.reject(found.err);
    const topic = prepTopic(found.topic);
    return sleep(320).then(() => {
      const remaining = [];
      const baseTs = nowMs();
      job.failed.forEach((f, i) => {
        if (f.error.retryable) {
          const p = pickPartition(topic, job.req.partition, f.item.keyBytes);
          appendRecord(topic, p, f.item.keyBytes, f.item.valueBytes, [], baseTs + i);
        } else {
          remaining.push(f);
        }
      });
      job.failed = remaining;
      return {
        jobId: req.job_id, total: job.total, succeeded: job.total - remaining.length,
        failed: remaining.map((f) => ({ lineNo: f.lineNo, error: f.error })),
      };
    });
  }

  function job_close(req) {
    jobs.delete(req.job_id);
    return Promise.resolve();
  }

  // ---------------------------------------------------------------------------
  // 连接管理与连接测试
  // ---------------------------------------------------------------------------
  const HOSTPORT_RE = /^(\[[0-9a-fA-F:]+\]|[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?):(\d{1,5})$/;

  function validateBootstrap(b) {
    const s = String(b == null ? '' : b).trim();
    if (!s) return '请输入 Bootstrap Servers（host:port，多个用逗号分隔）';
    const parts = s.split(',').map((x) => x.trim()).filter(Boolean);
    for (const part of parts) {
      const m = HOSTPORT_RE.exec(part);
      if (!m) return '格式非法：「' + part + '」应为 host:port（如 localhost:9092；IPv6 写作 [::1]:9092）';
      const port = Number(m[3]);
      if (port < 1 || port > 65535) return '端口超出范围（1–65535）：「' + part + '」';
    }
    return null;
  }

  function parseHostPort(bootstrap) {
    const first = String(bootstrap || '').split(',')[0].trim();
    const m = HOSTPORT_RE.exec(first);
    if (!m) return { host: first, port: 9092 };
    return { host: m[1].replace(/^\[|\]$/g, ''), port: Number(m[3]) };
  }

  function validateDraft(draft, secrets, existingId) {
    const errors = [];
    if (!draft.name || !String(draft.name).trim()) errors.push({ field: 'name', message: '请输入连接名称' });
    const bErr = validateBootstrap(draft.bootstrapServers);
    if (bErr) errors.push({ field: 'bootstrapServers', message: bErr });
    const prot = draft.securityProtocol;
    if (['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].indexOf(prot) < 0) errors.push({ field: 'securityProtocol', message: '安全协议无效' });
    const isSasl = prot === 'SASL_PLAINTEXT' || prot === 'SASL_SSL';
    const isTls = prot === 'SSL' || prot === 'SASL_SSL';
    if (isSasl) {
      const mech = draft.sasl && draft.sasl.mechanism;
      if (['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'].indexOf(mech) < 0) errors.push({ field: 'saslMechanism', message: '请选择 SASL 机制' });
      if (!draft.sasl || !String(draft.sasl.username || '').trim()) errors.push({ field: 'saslUsername', message: '请输入 SASL 用户名' });
      const provided = secrets && secrets.saslPassword;
      const stored = existingId && db.secrets[existingId] && db.secrets[existingId].saslPassword;
      if (!provided && !stored) errors.push({ field: 'saslPassword', message: '请输入 SASL 密码（将存入操作系统凭据库）' });
    }
    if (isTls && draft.tls) {
      const hasCert = !!(draft.tls.clientCertPath && draft.tls.clientCertPath.trim());
      const hasKey = !!(draft.tls.clientKeyPath && draft.tls.clientKeyPath.trim());
      if (hasCert !== hasKey) errors.push({ field: 'clientKeyPath', message: '双向认证（mTLS）需同时提供客户端证书与私钥（BR-C04）' });
    }
    return errors;
  }

  function simulateNetworkError(draft, secrets, existingId, connectTimeoutMs) {
    const hp = parseHostPort(draft.bootstrapServers);
    const host = hp.host;
    const prot = draft.securityProtocol;
    const timeoutS = Math.max(1, Math.round((connectTimeoutMs || db.settings.connectTimeoutMs) / 1000));
    if (/^10\.255\./.test(host) || /timeout/i.test(host)) {
      return kmErr('connection_timeout', '连接超时（' + timeoutS + 's），请检查网络、防火墙或地址端口', { hint: '确认地址端口可达；可点击「编辑连接」修正后重试（EX-03）', raw: 'Local: Timed out', retryable: true });
    }
    if (/bad-host|nonexist|no-such|invalid-dns/i.test(host)) {
      return kmErr('dns_failure', '无法解析主机 ' + host + '，请检查地址与网络 / DNS', { hint: '确认主机名拼写正确且可被 DNS 解析（EX-02）', raw: 'DNS lookup failed', retryable: true });
    }
    if (/refused/i.test(host)) {
      return kmErr('connection_refused', '连接被拒绝（Connection refused）：' + host + ':' + hp.port + ' 未监听', { hint: '确认 Broker 进程已启动并监听该端口（EX-03）', raw: 'Connection refused', retryable: true });
    }
    const isSasl = prot === 'SASL_PLAINTEXT' || prot === 'SASL_SSL';
    const isTls = prot === 'SSL' || prot === 'SASL_SSL';
    if (isTls) {
      const ca = String((draft.tls && draft.tls.caPath) || '').toLowerCase();
      if (ca.includes('expired') || ca.includes('untrusted')) {
        return kmErr('tls_error', 'TLS 证书校验失败（主机 ' + host + '）：证书链不可信或已过期', { hint: '请提供正确的 CA 证书（PEM 格式）；或（慎用）关闭主机名校验（EX-04）', raw: 'SSL certificate verify failed', retryable: false });
      }
    }
    if (isSasl) {
      const pw = (secrets && secrets.saslPassword) || (existingId && db.secrets[existingId] && db.secrets[existingId].saslPassword) || '';
      if (pw === 'wrong') {
        return kmErr('auth_failed', '认证失败：请检查用户名、密码与 SASL 机制', { hint: '确认用户名 / 密码正确，且机制与服务端配置一致（EX-05）', raw: 'SASL Authentication failed', retryable: true });
      }
    }
    return null;
  }

  function connection_test(draft, secrets) {
    const errors = validateDraft(draft, secrets, draft && draft.id);
    if (errors.length) {
      return sleep(60).then(() => ({
        ok: false, elapsedMs: 0,
        error: kmErr('invalid_input', errors[0].message, { field: errors[0].field, hint: '请修正表单后再测试' }),
      }));
    }
    const started = nowMs();
    return sleep(650).then(() => {
      const err = simulateNetworkError(draft, secrets, draft.id, db.settings.connectTimeoutMs);
      if (err) return { ok: false, elapsedMs: nowMs() - started, error: err };
      return {
        ok: true, brokerCount: 3, clusterId: 'kafka-monitor-demo-cluster',
        elapsedMs: Math.max(180, nowMs() - started),
      };
    });
  }

  function connection_save(draft, secrets) {
    const errors = validateDraft(draft, secrets, draft && draft.id);
    if (errors.length) {
      return sleep(80).then(() => Promise.reject(kmErr('invalid_input', errors[0].message, { field: errors[0].field, hint: '请修正表单后重试' })));
    }
    return sleep(180).then(() => {
      const now = nowIso();
      const clean = {
        name: String(draft.name).trim(),
        bootstrapServers: String(draft.bootstrapServers).trim(),
        securityProtocol: draft.securityProtocol,
        note: draft.note || '',
      };
      if (draft.securityProtocol === 'SASL_PLAINTEXT' || draft.securityProtocol === 'SASL_SSL') {
        clean.sasl = { mechanism: draft.sasl.mechanism, username: String(draft.sasl.username || '').trim() };
      }
      if (draft.securityProtocol === 'SSL' || draft.securityProtocol === 'SASL_SSL') {
        clean.tls = {
          caPath: (draft.tls && draft.tls.caPath) || '',
          clientCertPath: (draft.tls && draft.tls.clientCertPath) || '',
          clientKeyPath: (draft.tls && draft.tls.clientKeyPath) || '',
          verifyHostname: draft.tls ? draft.tls.verifyHostname !== false : true,
        };
      }
      let id = draft.id;
      if (id && connById(id)) {
        const cur = connById(id);
        Object.assign(cur, clean, { updatedAt: now });
      } else {
        id = 'c' + (++connSeq);
        db.connections.push(Object.assign({ id, createdAt: now, updatedAt: now }, clean));
        db.secrets[id] = {};
        db.clusters[id] = MD.createCluster();
      }
      if (secrets) {
        db.secrets[id] = db.secrets[id] || {};
        if (secrets.saslPassword) db.secrets[id].saslPassword = secrets.saslPassword;
        if (secrets.sslKeyPassword) db.secrets[id].sslKeyPassword = secrets.sslKeyPassword;
      }
      return connectionSummary(connById(id));
    });
  }

  function connection_delete(id) {
    const i = db.connections.findIndex((c) => c.id === id);
    if (i < 0) return Promise.reject(kmErr('unknown', '连接不存在或已删除'));
    db.connections.splice(i, 1);
    delete db.secrets[id];
    delete db.clusters[id];
    return Promise.resolve();
  }

  function connection_get(id) {
    const c = connById(id);
    if (!c) return Promise.reject(kmErr('unknown', '连接不存在'));
    return Promise.resolve(connDetail(c));
  }

  function connections_list() {
    return sleep(90).then(() => db.connections.map(connectionSummary));
  }

  function cluster_connect(id) {
    const c = connById(id);
    if (!c) return Promise.reject(kmErr('unknown', '连接不存在'));
    const started = nowMs();
    return sleep(650).then(() => {
      const err = simulateNetworkError(c, null, id, db.settings.connectTimeoutMs);
      if (err) throw err;
      let cluster = db.clusters[id];
      if (!cluster) { cluster = MD.createCluster(); db.clusters[id] = cluster; }
      return { connection_id: id, brokerCount: cluster.brokers.length, clusterId: cluster.clusterId };
    });
  }

  function cluster_disconnect(id) {
    return sleep(60).then(() => undefined);
  }

  function cluster_brokers(connection_id) {
    const cluster = clusterOf(connection_id);
    if (!cluster) return Promise.reject(kmErr('broker_unavailable', '连接未建立或已断开', { retryable: true }));
    return sleep(130).then(() => clone(cluster.brokers));
  }

  function topics_list(connection_id) {
    const cluster = clusterOf(connection_id);
    if (!cluster) return Promise.reject(kmErr('broker_unavailable', '连接未建立或已断开', { retryable: true }));
    return sleep(170).then(() => topicsListSorted(cluster));
  }

  function topic_partitions(connection_id, topic) {
    const found = requireTopic(connection_id, topic);
    if (found.err) return Promise.reject(found.err);
    return sleep(140).then(() => clone(found.topic.partitions));
  }

  function topic_properties(connection_id, topic) {
    const found = requireTopic(connection_id, topic);
    if (found.err) return Promise.reject(found.err);
    return sleep(150).then(() => clone(found.topic.properties));
  }

  function topic_create(connection_id, req) {
    const cluster = clusterOf(connection_id);
    if (!cluster) return Promise.reject(kmErr('broker_unavailable', '连接未建立或已断开', { retryable: true }));
    const name = String(req.name == null ? '' : req.name);
    const fail = (code, message, hint, field) => sleep(260).then(() => Promise.reject(kmErr(code, message, { hint, field })));
    if (!name) return fail('invalid_topic', 'Topic 名称不能为空', '请输入符合 Kafka 规则的名称（仅 a-zA-Z0-9._-，长度 1–249）', 'name');
    if (name.length > 249) return fail('invalid_topic', 'Topic 名称过长（' + name.length + ' > 249）', '请缩短名称', 'name');
    if (name === '.' || name === '..') return fail('invalid_topic', 'Topic 名称不能为 . 或 ..', '请更换名称', 'name');
    if (!/^[a-zA-Z0-9._-]+$/.test(name)) return fail('invalid_topic', 'Topic 名称含非法字符：仅允许 a-zA-Z0-9._-', '请移除非法字符后重试', 'name');
    if (topicOf(cluster, name)) return fail('topic_already_exists', 'Topic「' + name + '」已存在（TOPIC_ALREADY_EXISTS）', '请更换名称后重试（EX-18）', 'name');
    if (!Number.isInteger(req.partitions) || req.partitions < 1) return fail('invalid_partition_count', '分区数必须为 ≥1 的整数', '请输入 1 或更大的整数', 'partitions');
    if (!Number.isInteger(req.replicationFactor) || req.replicationFactor < 1 || req.replicationFactor > cluster.brokers.length) {
      return fail('invalid_replication_factor', '副本数 ' + req.replicationFactor + ' 超出范围：可用 Broker 数为 ' + cluster.brokers.length + '（INVALID_REPLICATION_FACTOR）', '请将副本数调整为 1–' + cluster.brokers.length, 'replicationFactor');
    }
    return sleep(300).then(() => {
      const overrides = {};
      (req.configs || []).forEach((c) => { if (c.key && String(c.key).trim()) overrides[String(c.key).trim()] = String(c.value == null ? '' : c.value); });
      const configs = MD.topicConfigs(overrides);
      const emptyStarts = Array.from({ length: req.partitions }, () => 0);
      const topic = buildEmptyTopic(name, req.partitions, req.replicationFactor, configs, emptyStarts, cluster.brokers.length);
      cluster.topics.push(topic);
      return clone(topic.properties);
    });
  }

  function buildEmptyTopic(name, partitionCount, replicationFactor, configs, emptyStarts, brokerCount) {
    const partitions = [];
    for (let p = 0; p < partitionCount; p++) {
      const leader = p % brokerCount;
      const replicas = Array.from({ length: replicationFactor }, (_, i) => (leader + i) % brokerCount);
      partitions.push({ partition: p, leader, replicas, isr: replicas.slice(), logStart: String(emptyStarts[p] || 0), logEnd: String(emptyStarts[p] || 0), sizeBytes: null });
    }
    const internal = name.startsWith('__');
    return {
      summary: { name, partitionCount, replicationFactor, internal },
      partitions,
      properties: { name, internal, partitionCount, replicationFactor, configs: clone(configs) },
      prefs: { keyContentType: 'auto', valueContentType: 'auto' },
      records: Array.from({ length: partitionCount }, () => []),
      rrCounter: 0,
    };
  }

  function topic_prefs_get(connection_id, topic) {
    const found = requireTopic(connection_id, topic);
    if (found.err) return Promise.reject(found.err);
    return sleep(30).then(() => clone(found.topic.prefs));
  }

  function topic_prefs_save(connection_id, topic, prefs) {
    const found = requireTopic(connection_id, topic);
    if (found.err) return Promise.reject(found.err);
    const allowed = ['auto', 'hex', 'string', 'json'];
    if (allowed.indexOf(prefs.keyContentType) < 0 || allowed.indexOf(prefs.valueContentType) < 0) {
      return Promise.reject(kmErr('invalid_input', '内容类型无效：仅支持 auto / hex / string / json（MVP 范围）'));
    }
    return sleep(90).then(() => {
      found.topic.prefs = { keyContentType: prefs.keyContentType, valueContentType: prefs.valueContentType };
    });
  }

  function groups_list(connection_id) {
    const cluster = clusterOf(connection_id);
    if (!cluster) return Promise.reject(kmErr('broker_unavailable', '连接未建立或已断开', { retryable: true }));
    return sleep(360).then(() => cluster.groups.map((g) => groupSummaryOf(cluster, g)));
  }

  function group_detail(connection_id, group_id) {
    const cluster = clusterOf(connection_id);
    if (!cluster) return Promise.reject(kmErr('broker_unavailable', '连接未建立或已断开', { retryable: true }));
    const g = cluster.groups.find((x) => x.groupId === group_id);
    if (!g) return Promise.reject(kmErr('unknown', '消费组「' + group_id + '」不存在或已被删除', { hint: '请刷新消费组列表后重试' }));
    return sleep(320).then(() => buildGroupDetail(cluster, g));
  }

  // ---------------------------------------------------------------------------
  // 设置 / 应用信息
  // ---------------------------------------------------------------------------
  function settings_get() { return Promise.resolve(clone(db.settings)); }

  function settings_update(patch) {
    const next = Object.assign({}, db.settings, patch || {});
    const fail = (field, message) => Promise.reject(kmErr('invalid_input', message, { field, hint: '请修正后重试' }));
    if (!Number.isInteger(next.defaultFetchCount) || next.defaultFetchCount < 1 || next.defaultFetchCount > 1000) return fail('defaultFetchCount', '默认拉取条数必须为 1–1000 的整数');
    if (!Number.isInteger(next.detailRenderLimitBytes) || next.detailRenderLimitBytes < 1048576 || next.detailRenderLimitBytes > 16777216) return fail('detailRenderLimitBytes', '单条详情显示上限须在 1–16 MiB 之间');
    if (['yyyy-MM-dd HH:mm:ss.SSS', 'iso', 'HH:mm:ss.SSS'].indexOf(next.timestampFormat) < 0) return fail('timestampFormat', '时间戳格式无效');
    if (!Number.isInteger(next.connectTimeoutMs) || next.connectTimeoutMs < 1000 || next.connectTimeoutMs > 60000) return fail('connectTimeoutMs', '连接超时须在 1–60 秒之间');
    if (!Number.isInteger(next.sendTimeoutMs) || next.sendTimeoutMs < 1000 || next.sendTimeoutMs > 120000) return fail('sendTimeoutMs', '发送超时须在 1–120 秒之间');
    if (typeof next.showInternalTopics !== 'boolean') return fail('showInternalTopics', '显示内部 Topic 必须为布尔值');
    if (next.language !== 'zh-CN') return fail('language', '界面语言仅支持简体中文（英文为 P2）');
    if (['info', 'debug'].indexOf(next.logLevel) < 0) return fail('logLevel', '日志级别无效');
    return sleep(80).then(() => { db.settings = next; return clone(next); });
  }

  function app_info() { return Promise.resolve(clone(db.appInfo)); }

  window.KmMockApi = {
    // 设置与通用
    app_info, settings_get, settings_update,
    // 连接
    connections_list, connection_get, connection_save, connection_delete, connection_test,
    cluster_connect, cluster_disconnect,
    // 浏览
    cluster_brokers, topics_list, topic_partitions, topic_properties, topic_create,
    topic_prefs_get, topic_prefs_save,
    // 消费组
    groups_list, group_detail,
    // 消息
    messages_fetch, messages_cancel, dataset_release, message_render, messages_filter, message_save,
    message_send, message_send_batch, batch_retry, job_close,
    // 仅供前端本地即时校验复用（真实实现中后端会重新校验）
    _validateSingle: validateSingle, _validateBatch: validateBatch, _parseHexInput: parseHexInput,
    _db: db,
  };
})();
