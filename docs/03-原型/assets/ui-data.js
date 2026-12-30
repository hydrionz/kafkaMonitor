/*
 * Kafka Monitor 交互原型 · P-04 消息数据页（Topic 级 / 分区级统一组件）
 * 对应 02 §5.3 P-04：读取条、过滤栏、消息列表、详情面板（Key/Value/Headers 查看器）、空/加载/错误/取消态。
 * 数据通过 mock-api 的 messages_fetch / messages_cancel / message_render / messages_filter / message_save 获取。
 */
(function () {
  'use strict';

  const KM = window.KM;
  const A = window.KmMockApi;
  const icon = KM.icon;
  const esc = KM.esc;

  const FIELD_DEFS = [
    ['key', 'Key'],
    ['value', 'Value'],
    ['header_key', 'Header Key'],
    ['header_value', 'Header Value'],
    ['offset', 'Offset'],
  ];
  const POSITIONS = ['oldest', 'newest', 'from_offset', 'from_timestamp', 'to_timestamp'];

  function findTopicSummary(connId, topic) {
    const c = KM.state.clusters[connId];
    return c && c.topics ? c.topics.find((t) => t.name === topic) : null;
  }
  function partitionMeta(tab) {
    const st = tab.state;
    const arr = st.partitionsMeta;
    if (!arr) return null;
    return arr.find((p) => p.partition === tab.partition) || null;
  }
  function approxCount(meta) {
    try { return (BigInt(meta.logEnd) - BigInt(meta.logStart)).toString(); } catch (e) { return '-'; }
  }
  function shorten(s, n) {
    s = String(s == null ? '' : s);
    return s.length > n ? s.slice(0, n) + '…' : s;
  }
  function safeTitle(s) {
    return String(s == null ? '' : s).replace(/\s+/g, ' ').slice(0, 400);
  }
  function tsTypeLabel(t) {
    return t === 'create' ? 'CreateTime' : t === 'append' ? 'LogAppendTime' : '时间类型未知';
  }

  // ---------------------------------------------------------------------------
  // 状态
  // ---------------------------------------------------------------------------
  function init(tab, params) {
    const s = KM.state.settings;
    const st = {
      position: 'oldest',
      limit: String(s.defaultFetchCount),
      offsetText: '',
      tsValue: '2026-12-30T14:30:00',
      loading: false,
      jobId: null,
      datasetId: null,
      rows: [],
      notices: [],
      requestedPerPartition: 0,
      summary: null,
      elapsedMs: null,
      fetchError: null,
      cancelled: false,
      inputError: null,
      filter: { fields: ['key', 'value'], mode: 'substring', query: '', matched: null, active: false, filterError: null, matchedDatasetId: null },
      selectedIndex: null,
      detail: null,
      detailCache: {},
      prefs: { keyContentType: 'auto', valueContentType: 'auto' },
      staleNotice: false,
      metaLoaded: false,
      partitionsMeta: null,
      _params: params || {},
      _filterTimer: null,
    };
    tab.state = st;
    applyParamsToState(tab, st._params);
    return st;
  }

  function applyParamsToState(tab, p) {
    const st = tab.state;
    if (!p) return;
    if (p.pos && POSITIONS.indexOf(p.pos) >= 0) {
      if (p.pos === 'from_offset' && tab.kind !== 'partition-data') st.position = 'oldest';
      else st.position = p.pos;
    }
    if (p.offset != null && p.offset !== '') st.offsetText = String(p.offset);
    if (p.ts) {
      let v = String(p.ts);
      if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(v)) v += ':00';
      st.tsValue = v;
    }
    if (p.limit != null && /^\d+$/.test(String(p.limit))) st.limit = String(p.limit);
    if (p.filter) { st.filter.query = String(p.filter); }
    if (p.vfmt && ['auto', 'hex', 'string', 'json', 'xml'].indexOf(p.vfmt) >= 0) st.prefs.valueContentType = p.vfmt;
    if (p.kfmt && ['auto', 'hex', 'string', 'json', 'xml'].indexOf(p.kfmt) >= 0) st.prefs.keyContentType = p.kfmt;
  }

  function syncToolbarFromState(tab) {
    const root = document.getElementById('dv-root');
    if (!root) return;
    const st = tab.state;
    const pos = root.querySelector('#dv-pos'); if (pos) pos.value = st.position;
    const off = root.querySelector('#dv-offset'); if (off) off.value = st.offsetText;
    const ts = root.querySelector('#dv-ts'); if (ts) ts.value = st.tsValue;
    const lim = root.querySelector('#dv-limit'); if (lim) lim.value = st.limit;
    root.querySelectorAll('#dv-fields input').forEach((cb) => { cb.checked = st.filter.fields.indexOf(cb.value) >= 0; });
    root.querySelectorAll('#dv-mode input').forEach((rb) => { rb.checked = rb.value === st.filter.mode; });
    const q = root.querySelector('#dv-query'); if (q) q.value = st.filter.query;
    syncConditionalInputs(tab);
  }

  function syncConditionalInputs(tab) {
    const root = document.getElementById('dv-root');
    if (!root) return;
    const st = tab.state;
    const ow = root.querySelector('#dv-offset-wrap'); if (ow) ow.classList.toggle('hidden', st.position !== 'from_offset');
    const tw = root.querySelector('#dv-ts-wrap'); if (tw) tw.classList.toggle('hidden', st.position !== 'from_timestamp' && st.position !== 'to_timestamp');
  }

  async function onOpen(tab) {
    const st = tab.state;
    try {
      const [prefs, parts] = await Promise.all([KM.ensurePrefs(tab.connId, tab.subject), KM.ensurePartitions(tab.connId, tab.subject)]);
      st.prefs = prefs;
      st.partitionsMeta = parts;
      st.metaLoaded = true;
      applyParamsToState(tab, st._params); // 恢复深链参数指定的查看格式（vfmt / kfmt）
    } catch (e) {
      KM.toast('加载 Topic 元数据失败：' + (e && e.message ? e.message : e), 'error');
    }
    if (KM.activeTab() && KM.activeTab().id === tab.id) KM.renderWorkspace();
    await runParams(tab, st._params);
  }

  async function onParams(tab, params) {
    applyParamsToState(tab, params || {});
    syncToolbarFromState(tab);
    repaint(tab);
    await runParams(tab, params || {});
  }

  async function runParams(tab, p) {
    if (!p) return;
    syncToolbarFromState(tab);
    if (p.auto === '1' || p.auto === 'true') {
      const ok = await doFetch(tab);
      if (ok && p.select) {
        const parts = String(p.select).split(':');
        const idx = tab.state.rows.findIndex((r) => String(r.partition) === parts[0] && String(r.offset) === parts[1]);
        if (idx >= 0) await selectRow(tab, idx);
        else KM.toast('未找到 select 指定的消息：' + p.select, 'warn');
      }
    }
  }

  function onClose(tab) {
    const st = tab.state;
    if (st._filterTimer) clearTimeout(st._filterTimer);
    if (st.datasetId) A.dataset_release(st.datasetId);
  }

  // ---------------------------------------------------------------------------
  // 视图模板
  // ---------------------------------------------------------------------------
  function render(tab) {
    const st = tab.state;
    const isPartition = tab.kind === 'partition-data';
    const sm = findTopicSummary(tab.connId, tab.subject);
    const partCount = sm ? sm.partitionCount : (st.partitionsMeta ? st.partitionsMeta.length : '…');
    const meta = partitionMeta(tab);
    const title = isPartition ? tab.subject + ' / Partition ' + tab.partition : tab.subject;
    const sub = isPartition
      ? (meta
        ? 'Leader ' + (meta.leader == null ? '-' : meta.leader) + ' · Start ' + meta.logStart + ' · End ' + meta.logEnd + ' · 约 ' + approxCount(meta) + ' 条 · 连接 ' + KM.connName(tab.connId)
        : '正在读取分区元数据…')
      : partCount + ' 分区 · 副本数 ' + (sm ? sm.replicationFactor : '-') + ' · 连接 ' + KM.connName(tab.connId);

    const fieldsHtml = FIELD_DEFS.map(([v, lb]) =>
      '<label class="chk"><input type="checkbox" value="' + v + '"' + (st.filter.fields.indexOf(v) >= 0 ? ' checked' : '') + ' /> ' + lb + '</label>'
    ).join('');

    return (
      '<div class="dv" id="dv-root">' +
        '<div class="view-head">' +
          '<div class="view-title-wrap">' +
            '<h1 class="view-title">' + icon(isPartition ? 'partition' : 'topic') + ' <span class="mono">' + esc(title) + '</span></h1>' +
            '<div class="view-sub">' + esc(sub) + '</div>' +
          '</div>' +
          '<div class="view-actions">' +
            '<button type="button" class="btn" data-act="refresh">' + icon('refresh') + ' 刷新</button>' +
            '<button type="button" class="btn primary" data-act="open-send">' + icon('send') + ' 发送消息' + (isPartition ? '（分区 ' + tab.partition + '）' : '') + '</button>' +
          '</div>' +
        '</div>' +

        '<div class="card dv-toolbar">' +
          '<div class="dv-row">' +
            '<label class="dv-label" for="dv-pos">读取位置</label>' +
            '<select class="select" id="dv-pos" aria-label="读取位置">' +
              '<option value="oldest"' + (st.position === 'oldest' ? ' selected' : '') + '>Oldest（最早）</option>' +
              '<option value="newest"' + (st.position === 'newest' ? ' selected' : '') + '>Newest（最新）</option>' +
              '<option value="from_offset"' + (st.position === 'from_offset' ? ' selected' : '') + (isPartition ? '' : ' disabled') + '>From Offset' + (isPartition ? '' : '（仅分区级可用）') + '</option>' +
              '<option value="from_timestamp"' + (st.position === 'from_timestamp' ? ' selected' : '') + '>From Timestamp</option>' +
              '<option value="to_timestamp"' + (st.position === 'to_timestamp' ? ' selected' : '') + '>To Timestamp</option>' +
            '</select>' +
            '<span class="dv-inline' + (st.position === 'from_offset' ? '' : ' hidden') + '" id="dv-offset-wrap">' +
              '<label class="dv-label" for="dv-offset">Offset（含）</label>' +
              '<input class="input mono" id="dv-offset" type="text" inputmode="numeric" style="width:110px" value="' + esc(st.offsetText) + '" placeholder="如 1005" />' +
            '</span>' +
            '<span class="dv-inline' + (st.position === 'from_timestamp' || st.position === 'to_timestamp' ? '' : ' hidden') + '" id="dv-ts-wrap">' +
              '<label class="dv-label" for="dv-ts">时间（本地时区）</label>' +
              '<input class="input" id="dv-ts" type="datetime-local" step="1" value="' + esc(st.tsValue) + '" />' +
            '</span>' +
            '<label class="dv-label" for="dv-limit">条数</label>' +
            '<input class="input" id="dv-limit" type="number" min="1" max="1000" style="width:88px" value="' + esc(st.limit) + '" />' +
            '<span class="dv-hint">每分区最多 N 条（1–1000）</span>' +
            '<span class="dv-spacer"></span>' +
            '<button type="button" class="btn primary" id="dv-pull" data-act="pull">' + icon('play') + ' 拉取</button>' +
            '<button type="button" class="btn" id="dv-cancel" data-act="cancel" disabled>' + icon('stop') + ' 取消</button>' +
          '</div>' +
          '<div class="dv-error hidden" id="dv-input-error"></div>' +
          '<div class="dv-row dv-filter-row">' +
            '<span class="dv-label">过滤字段</span>' +
            '<span class="chk-group" id="dv-fields">' + fieldsHtml + '</span>' +
            '<span class="radio-group" id="dv-mode">' +
              '<label class="chk"><input type="radio" name="dv-mode" value="substring"' + (st.filter.mode === 'substring' ? ' checked' : '') + ' /> 子串</label>' +
              '<label class="chk"><input type="radio" name="dv-mode" value="regex"' + (st.filter.mode === 'regex' ? ' checked' : '') + ' /> 正则</label>' +
            '</span>' +
            '<input class="input grow" id="dv-query" type="text" placeholder="过滤已加载消息（不区分大小写子串 / 正则；按自动模式文本匹配）" value="' + esc(st.filter.query) + '" />' +
            '<span class="dv-count" id="dv-count"></span>' +
            '<button type="button" class="btn sm" data-act="clear-filter">清除</button>' +
          '</div>' +
          '<div class="dv-error hidden" id="dv-filter-error"></div>' +
          '<div class="dv-hintline" id="dv-summary"></div>' +
        '</div>' +

        '<div id="dv-notices"></div>' +
        '<div class="card dv-list" id="dv-list"></div>' +
        '<div class="card dv-detail" id="dv-detail"></div>' +
      '</div>'
    );
  }

  // ---------------------------------------------------------------------------
  // 事件绑定（委托在 #dv-root 上，子容器重绘不丢监听）
  // ---------------------------------------------------------------------------
  function bind(tab, ws) {
    const root = ws.querySelector('#dv-root');
    if (!root) return;
    const st = tab.state;

    root.addEventListener('click', (e) => {
      const actEl = e.target.closest('[data-act]');
      if (actEl) {
        e.stopPropagation();
        const act = actEl.dataset.act;
        if (act === 'refresh' || act === 'pull' || act === 'pull-again') { doFetch(tab); return; }
        if (act === 'cancel') { if (st.jobId) A.messages_cancel(st.jobId); return; }
        if (act === 'clear-filter') {
          st.filter.query = ''; st.filter.matched = null; st.filter.active = false; st.filter.filterError = null;
          const q = root.querySelector('#dv-query'); if (q) q.value = '';
          applyFilter(tab);
          return;
        }
        if (act === 'open-send') {
          KM.openSendDialog({ connId: tab.connId, topic: tab.subject, partition: tab.kind === 'partition-data' ? tab.partition : null });
          return;
        }
        if (act === 'fmt') {
          const scope = actEl.dataset.scope;
          const fmt = actEl.dataset.fmt;
          if (actEl.disabled) return;
          if (scope === 'header') setHeaderFormat(tab, fmt); else setFormat(tab, scope, fmt);
          return;
        }
        if (act === 'header') { toggleHeader(tab, Number(actEl.dataset.index)); return; }
        if (act === 'save') { KM.openSaveMessageDialog(tab, actEl.dataset.scope, actEl.dataset.fmt || null); return; }
        return;
      }
      const rowEl = e.target.closest('[data-row]');
      if (rowEl) { selectRow(tab, Number(rowEl.dataset.row)); }
    });

    root.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' || e.key === ' ') {
        const rowEl = e.target.closest('[data-row]');
        if (rowEl && e.target === rowEl) { e.preventDefault(); selectRow(tab, Number(rowEl.dataset.row)); }
      }
    });

    const posEl = root.querySelector('#dv-pos');
    posEl.addEventListener('change', () => {
      st.position = posEl.value; st.inputError = null;
      syncConditionalInputs(tab);
      repaint(tab);
    });
    root.querySelector('#dv-limit').addEventListener('input', (e) => { st.limit = e.target.value; st.inputError = null; repaint(tab); });
    root.querySelector('#dv-offset').addEventListener('input', (e) => { st.offsetText = e.target.value; st.inputError = null; repaint(tab); });
    root.querySelector('#dv-ts').addEventListener('input', (e) => { st.tsValue = e.target.value; st.inputError = null; repaint(tab); });

    root.querySelector('#dv-fields').addEventListener('change', () => {
      const checked = [];
      root.querySelectorAll('#dv-fields input').forEach((cb) => { if (cb.checked) checked.push(cb.value); });
      st.filter.fields = FIELD_DEFS.map((d) => d[0]).filter((f) => checked.indexOf(f) >= 0);
      applyFilter(tab);
    });
    root.querySelector('#dv-mode').addEventListener('change', (e) => {
      if (e.target.name === 'dv-mode') { st.filter.mode = e.target.value; applyFilter(tab); }
    });
    root.querySelector('#dv-query').addEventListener('input', (e) => {
      st.filter.query = e.target.value;
      if (st._filterTimer) clearTimeout(st._filterTimer);
      st._filterTimer = setTimeout(() => applyFilter(tab), 200); // 200 ms 防抖（02 P-04 过滤栏）
    });

    syncConditionalInputs(tab);
    repaint(tab);
  }

  // ---------------------------------------------------------------------------
  // 拉取 / 取消
  // ---------------------------------------------------------------------------
  async function doFetch(tab) {
    const st = tab.state;
    if (st.loading) return false;
    const isPartition = tab.kind === 'partition-data';
    st.inputError = null;

    const limitNum = Number(st.limit);
    if (!Number.isInteger(limitNum) || limitNum < 1 || limitNum > 1000) {
      st.inputError = '条数必须为 1–1000 的整数（BR-M01）';
      repaint(tab);
      return false;
    }
    const sm = findTopicSummary(tab.connId, tab.subject);
    const partCount = isPartition ? 1 : (sm ? sm.partitionCount : (st.partitionsMeta ? st.partitionsMeta.length : 1));
    if (!isPartition && partCount * limitNum > 10000) {
      st.inputError = '分区数 × 条数 = ' + (partCount * limitNum) + '，超过 10,000 上限：请调小条数（当前分区数 ' + partCount + '，BR-M01）';
      repaint(tab);
      return false;
    }

    let start;
    if (st.position === 'oldest') start = { kind: 'oldest' };
    else if (st.position === 'newest') start = { kind: 'newest' };
    else if (st.position === 'from_offset') {
      if (!isPartition) { st.inputError = 'From Offset 仅在分区级可用（BR-M02）'; repaint(tab); return false; }
      const t = String(st.offsetText == null ? '' : st.offsetText).trim();
      if (!/^\d+$/.test(t)) { st.inputError = 'Offset 必须为非负整数（如 1005），当前输入无效'; repaint(tab); return false; }
      start = { kind: 'from_offset', offset: t };
    } else {
      const ms = st.tsValue ? new Date(st.tsValue).getTime() : NaN;
      if (!Number.isFinite(ms)) { st.inputError = '请选择有效的日期时间'; repaint(tab); return false; }
      start = { kind: st.position, timestampMs: ms };
    }

    if (!KM.isConnected(tab.connId)) {
      st.fetchError = { code: 'broker_unavailable', message: '连接已断开，无法拉取消息', hint: '请先在左侧 Clusters 树中重新连接「' + KM.connName(tab.connId) + '」后重试（EX-07）', retryable: true };
      repaint(tab);
      return false;
    }

    const jobId = KM.uuid();
    st.loading = true;
    st.jobId = jobId;
    st.cancelled = false;
    st.fetchError = null;
    st.staleNotice = false;
    KM.registerTask(jobId, '拉取 ' + tab.subject + (isPartition ? ' / 分区 ' + tab.partition : '（主题级）'), () => { A.messages_cancel(jobId); });
    repaint(tab);

    const t0 = performance.now();
    try {
      const res = await A.messages_fetch({
        job_id: jobId, connection_id: tab.connId, topic: tab.subject,
        partition: isPartition ? tab.partition : null, start, maxPerPartition: limitNum,
      });
      const elapsed = Math.round(performance.now() - t0);
      const oldDs = st.datasetId;
      st.datasetId = res.datasetId;
      st.rows = res.rows;
      st.notices = res.notices;
      st.requestedPerPartition = res.requestedPerPartition;
      st.elapsedMs = elapsed;
      st.summary = '实际返回 ' + res.rows.length + ' 条（每分区最多 ' + limitNum + ' 条）· 耗时 ' + elapsed + ' ms';
      st.detailCache = {};
      st.detail = null;
      st.selectedIndex = null;
      st.filter.matched = null;
      st.filter.active = false;
      st.filter.matchedDatasetId = null;
      st.filter.filterError = null;
      if (oldDs) A.dataset_release(oldDs);
      st.loading = false;
      st.jobId = null;
      KM.unregisterTask(jobId);
      if (st.filter.query && st.filter.fields.length) await applyFilter(tab, true);
      repaint(tab);
      return true;
    } catch (e) {
      st.loading = false;
      st.jobId = null;
      KM.unregisterTask(jobId);
      if (e && e.code === 'cancelled') st.cancelled = true;
      else st.fetchError = e || { message: '拉取失败，请重试' };
      repaint(tab);
      return false;
    }
  }

  // ---------------------------------------------------------------------------
  // 过滤（messages_filter）
  // ---------------------------------------------------------------------------
  async function applyFilter(tab, silent) {
    const st = tab.state;
    const f = st.filter;
    if (!st.datasetId) {
      f.matched = null; f.active = false; f.filterError = null;
      if (!silent) repaint(tab);
      return;
    }
    const q = f.query;
    if (!q || !f.fields.length) {
      f.matched = null; f.active = false; f.filterError = null; f.matchedDatasetId = st.datasetId;
      if (!silent) repaint(tab);
      return;
    }
    const token = st.datasetId;
    try {
      const res = await A.messages_filter({ dataset_id: st.datasetId, criteria: { fields: f.fields.slice(), mode: f.mode, query: q } });
      if (st.datasetId !== token) return;
      f.matched = res.matchedIndices;
      f.active = true;
      f.filterError = null;
      f.matchedDatasetId = token;
    } catch (e) {
      if (st.datasetId !== token) return;
      f.filterError = e; // 非法正则：不应用过滤、保持上次有效结果（EX-13）
    }
    repaint(tab);
  }

  // ---------------------------------------------------------------------------
  // 详情：行选择与字段渲染（message_render）
  // ---------------------------------------------------------------------------
  function cacheKey(st, index, field, format) {
    return (st.datasetId || '') + '|' + index + '|' + field.kind + '|' + (field.kind === 'header' ? field.index : '') + '|' + format;
  }
  async function renderField(tab, index, field, format) {
    const st = tab.state;
    const key = cacheKey(st, index, field, format);
    if (st.detailCache[key]) return st.detailCache[key];
    const r = await A.message_render({ dataset_id: st.datasetId, index, field, format, limit_bytes: KM.state.settings.detailRenderLimitBytes });
    st.detailCache[key] = r;
    return r;
  }
  function pickInitialFormat(pref, textRendered) {
    if (pref === 'hex') return 'hex';
    if (pref === 'json') return textRendered.capabilities && textRendered.capabilities.json ? 'json' : 'text';
    if (pref === 'xml') return textRendered.capabilities && textRendered.capabilities.xml ? 'xml' : 'text';
    if (pref === 'string') return 'text';
    return textRendered.formatApplied ? 'text' : 'hex';
  }

  async function selectRow(tab, index) {
    const st = tab.state;
    if (st.datasetId == null || !st.rows[index]) return;
    st.selectedIndex = index;
    st.detail = { index, loading: true, key: null, value: null, headerIndex: null, headerFormat: 'text', headerRendered: null };
    repaint(tab);
    const token = index;
    try {
      const [kText, vText] = await Promise.all([
        renderField(tab, index, { kind: 'key' }, 'text'),
        renderField(tab, index, { kind: 'value' }, 'text'),
      ]);
      const kf = pickInitialFormat(st.prefs.keyContentType, kText);
      const vf = pickInitialFormat(st.prefs.valueContentType, vText);
      const [kr, vr] = await Promise.all([
        kf === 'text' ? kText : renderField(tab, index, { kind: 'key' }, kf),
        vf === 'text' ? vText : renderField(tab, index, { kind: 'value' }, vf),
      ]);
      if (st.selectedIndex !== token || !st.detail || st.detail.index !== token) return;
      st.detail = {
        index, loading: false,
        key: { format: kf, rendered: kr },
        value: { format: vf, rendered: vr },
        headerIndex: null, headerFormat: 'text', headerRendered: null,
      };
      repaint(tab);
    } catch (e) {
      if (st.selectedIndex === token) { st.detail = null; repaint(tab); }
      KM.toast('渲染失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  async function setFormat(tab, scope, fmt) {
    const st = tab.state;
    const d = st.detail;
    if (!d || d.loading || (scope !== 'key' && scope !== 'value')) return;
    const cur = d[scope];
    if (!cur || cur.format === fmt) return;
    const caps = (cur.rendered && cur.rendered.capabilities) || {};
    if (fmt === 'json' && !caps.json) return;
    if (fmt === 'xml' && !caps.xml) return;
    const index = d.index;
    cur.format = fmt;
    cur.loading = true;
    cur.rendered = null;
    repaint(tab);
    try {
      const r = await renderField(tab, index, { kind: scope }, fmt);
      if (st.detail !== d || d.index !== index || !d[scope] || d[scope].format !== fmt) return;
      d[scope] = { format: fmt, rendered: r };
      repaint(tab);
    } catch (e) {
      KM.toast('渲染失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  async function toggleHeader(tab, i) {
    const st = tab.state;
    const d = st.detail;
    if (!d || d.loading) return;
    const row = st.rows[d.index];
    if (!row || !row.headers[i]) return;
    if (d.headerIndex === i) {
      d.headerIndex = null; d.headerRendered = null; repaint(tab); return;
    }
    d.headerIndex = i; d.headerFormat = 'text'; d.headerRendered = null;
    repaint(tab);
    try {
      const r = await renderField(tab, d.index, { kind: 'header', index: i }, 'text');
      if (st.detail !== d || d.headerIndex !== i) return;
      d.headerRendered = r;
      repaint(tab);
    } catch (e) {
      KM.toast('渲染失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  async function setHeaderFormat(tab, fmt) {
    const st = tab.state;
    const d = st.detail;
    if (!d || d.loading || d.headerIndex == null) return;
    const cur = d.headerRendered;
    if (cur) {
      const caps = cur.capabilities || {};
      if (fmt === 'json' && !caps.json) return;
      if (fmt === 'xml' && !caps.xml) return;
    }
    if (d.headerFormat === fmt) return;
    const hi = d.headerIndex;
    d.headerFormat = fmt; d.headerRendered = null;
    repaint(tab);
    try {
      const r = await renderField(tab, d.index, { kind: 'header', index: hi }, fmt);
      if (st.detail !== d || d.headerIndex !== hi || d.headerFormat !== fmt) return;
      d.headerRendered = r;
      repaint(tab);
    } catch (e) {
      KM.toast('渲染失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  // ---------------------------------------------------------------------------
  // 渲染片段
  // ---------------------------------------------------------------------------
  function displayPreview(fp, pref) {
    if (!fp) return { text: '', isNull: false, trunc: false };
    if (fp.isNull) return { text: 'null', isNull: true, trunc: false };
    if (pref === 'hex') {
      if (fp.mode === 'hex') return { text: fp.preview, isNull: false, trunc: fp.truncated };
      const bytes = new TextEncoder().encode(fp.preview);
      const sub = bytes.subarray(0, 256);
      const hex = Array.from(sub, (b) => b.toString(16).padStart(2, '0').toUpperCase()).join(' ');
      const more = bytes.length > 256 || fp.truncated;
      return { text: hex + (more ? ' …' : ''), isNull: false, trunc: more };
    }
    if (pref === 'json') {
      if (fp.mode === 'text') {
        const raw = fp.preview.endsWith('…') ? fp.preview.slice(0, -1) : fp.preview;
        try {
          const v = JSON.parse(raw);
          if (v !== null && typeof v === 'object') return { text: JSON.stringify(v), isNull: false, trunc: fp.truncated };
        } catch (e) { /* 非法 JSON：回退自动文本 */ }
      }
      return { text: fp.preview, isNull: false, trunc: fp.truncated };
    }
    return { text: fp.preview, isNull: false, trunc: fp.truncated };
  }

  function summarizeHeaders(headers) {
    if (!headers || !headers.length) return { text: '-', title: '' };
    const full = headers.map((h) => h.key + '=' + (h.value.isNull ? 'null' : h.value.preview)).join(', ');
    return { text: shorten(full, 80), title: safeTitle(full) };
  }

  function emptyStateHtml(iconName, title, descHtml, spin) {
    return '<div class="empty-state">' +
      '<div class="empty-ico">' + icon(iconName, spin ? 'spin' : '') + '</div>' +
      '<div class="empty-title">' + esc(title) + '</div>' +
      '<div class="empty-desc">' + descHtml + '</div>' +
      '</div>';
  }

  function countText(st) {
    if (!st.datasetId) return '';
    const total = st.rows.length;
    if (st.filter.active && st.filter.matched) return '命中 ' + KM.fmtInt(st.filter.matched.length) + ' / ' + KM.fmtInt(total) + ' 条';
    return '共 ' + KM.fmtInt(total) + ' 条';
  }

  function summaryText(tab) {
    const st = tab.state;
    if (st.loading) return '<span class="dot-pulse"></span> 正在拉取…（' + esc(String(st.limit)) + ' 条/分区，可点击「取消」中止）';
    if (st.datasetId && st.summary) return esc(st.summary) + (st.filter.active && st.filter.matched ? ' · 过滤命中 ' + KM.fmtInt(st.filter.matched.length) + ' 条（客户端过滤，不重新请求 Kafka，BR-M05）' : '') + ' · 数据集 <span class="mono">' + esc(st.datasetId) + '</span>';
    return '<span class="muted">尚未拉取 — 选择读取位置与条数后点击「拉取」</span>';
  }

  function noticesHtml(tab) {
    const st = tab.state;
    let html = '';
    if (st.loading) {
      html += '<div class="banner info"><span class="dot-pulse"></span> 正在拉取消息…（每分区最多 ' + esc(String(st.limit)) + ' 条） <button type="button" class="link-btn" data-act="cancel">取消</button></div>';
    }
    if (st.staleNotice) {
      html += '<div class="banner info">' + icon('info') + ' 该 Topic 有新发送的消息。发送完成后不自动刷新列表（BR-S07），点击「拉取」或「刷新」查看。<button type="button" class="link-btn" data-act="pull-again">重新拉取</button></div>';
    }
    if (st.cancelled) {
      html += '<div class="banner info">' + icon('stop') + ' 已取消拉取：丢弃本次未完成结果，已保留上一次成功加载的结果（BR-M10）。</div>';
    }
    if (st.fetchError) {
      const e = st.fetchError;
      html += '<div class="banner error"><div class="banner-main">' + icon('warning') + ' <b>拉取失败：' + esc(e.message || '未知错误') + '</b>' +
        (e.hint ? '<div class="banner-sub">建议：' + esc(e.hint) + '</div>' : '') +
        (e.raw ? '<div class="banner-sub mono">原始错误：' + esc(e.raw) + '</div>' : '') +
        '</div><div class="banner-actions">' + (e.retryable !== false ? '<button type="button" class="btn sm" data-act="pull-again">' + icon('refresh') + ' 重试</button>' : '') + '</div></div>';
    }
    if (st.datasetId) {
      (st.notices || []).forEach((n) => {
        const isInfo = n.code === 'ACTUAL_LESS_THAN_REQUESTED';
        html += '<div class="banner ' + (isInfo ? 'info' : 'warn') + ' sm">' + icon(isInfo ? 'info' : 'warning') + ' ' + esc(n.message) + '</div>';
      });
    }
    return html;
  }

  function emptyReason(tab) {
    const st = tab.state;
    const ns = st.notices || [];
    const special = ns.filter((n) => ['NO_MESSAGES_AFTER', 'NO_MESSAGES_BEFORE', 'EMPTY_PARTITION', 'OFFSET_OUT_OF_RANGE', 'OFFSET_CLAMPED'].indexOf(n.code) >= 0);
    if (special.length) return special.map((n) => esc(n.message)).join('<br>');
    return '该读取条件下没有返回任何消息。' + (tab.kind === 'topic-data' ? '可尝试切换 Oldest / Newest 或调整时间范围。' : '可尝试调整 Offset 或时间范围（当前分区范围见上方元数据）。');
  }

  function listHtml(tab) {
    const st = tab.state;
    const isPartition = tab.kind === 'partition-data';
    if (st.loading && !st.datasetId) {
      return emptyStateHtml('refresh', '正在拉取消息…', '每分区最多 ' + esc(String(st.limit)) + ' 条 · 可点击「取消」中止（BR-M10）', true);
    }
    if (!st.datasetId) {
      return emptyStateHtml('topic', '尚未拉取消息',
        '选择读取位置与条数后点击「拉取」。' + (isPartition
          ? '分区级支持 Oldest / Newest / From Offset / From Timestamp / To Timestamp。'
          : '主题级读取每个分区最多 N 条后按时间升序合并（BR-M02 / BR-M03）；From Offset 仅分区级可用。'));
    }
    const total = st.rows.length;
    if (!total) return emptyStateHtml('search', '没有消息', emptyReason(tab));
    let indices = null;
    if (st.filter.active && st.filter.matched) indices = st.filter.matched;
    if (indices && !indices.length) {
      return emptyStateHtml('search', '没有匹配的消息', '命中 0 / ' + KM.fmtInt(total) + ' 条 · 试试调整关键字、字段选择或切换 子串 / 正则 模式');
    }
    const use = indices || st.rows.map((_, i) => i);
    const kPref = st.prefs.keyContentType || 'auto';
    const vPref = st.prefs.valueContentType || 'auto';
    const body = use.map((idx) => {
      const r = st.rows[idx];
      const kd = displayPreview(r.key, kPref);
      const vd = displayPreview(r.value, vPref);
      const hd = summarizeHeaders(r.headers);
      const sel = st.selectedIndex === idx;
      const kTitle = r.key.isNull ? 'null（Key 为空）' : safeTitle(r.key.preview) + (r.key.truncated ? ' …（超过 2 KiB 预览上限，已截断）' : '');
      const vTitle = r.value.isNull ? 'null（墓碑消息）' : safeTitle(r.value.preview) + (r.value.truncated ? ' …（超过 2 KiB 预览上限，已截断）' : '');
      return '<tr class="msg-row' + (sel ? ' selected' : '') + '" data-row="' + idx + '" tabindex="0" aria-selected="' + sel + '">' +
        (isPartition ? '' : '<td class="col-p mono">' + r.partition + '</td>') +
        '<td class="col-o mono">' + esc(r.offset) + '</td>' +
        '<td class="col-k mono' + (kd.isNull ? ' nullcell' : '') + '"><span class="cell-ell' + (kd.trunc ? ' trunc' : '') + '" title="' + esc(kTitle) + '">' + (kd.isNull ? '<i>null</i>' : esc(kd.text)) + '</span></td>' +
        '<td class="col-v mono' + (vd.isNull ? ' nullcell' : '') + '"><span class="cell-ell' + (vd.trunc ? ' trunc' : '') + '" title="' + esc(vTitle) + '">' + (vd.isNull ? '<i>null</i>' : esc(vd.text)) + '</span></td>' +
        '<td class="col-t mono">' + esc(KM.fmtTs(r.timestampMs)) + '</td>' +
        '<td class="col-h"><span class="cell-ell" title="' + esc(hd.title) + '">' + esc(hd.text) + '</span></td>' +
        '</tr>';
    }).join('');
    return (
      '<div class="table-scroll">' +
        '<table class="table msg-table">' +
          '<thead><tr>' +
            (isPartition ? '' : '<th class="col-p">Partition</th>') +
            '<th class="col-o">Offset</th><th class="col-k">Key</th><th class="col-v">Value</th><th class="col-t">Timestamp</th><th class="col-h">Headers</th>' +
          '</tr></thead>' +
          '<tbody>' + body + '</tbody>' +
        '</table>' +
      '</div>'
    );
  }

  function viewerHtml(o) {
    const caps = (o.rendered && o.rendered.capabilities) || { json: false, xml: false };
    const fmts = [['text', 'Text'], ['hex', 'Hex'], ['json', 'JSON'], ['xml', 'XML']];
    const seg = fmts.map(([f, lb]) => {
      const dis = (f === 'json' && !caps.json) || (f === 'xml' && !caps.xml);
      const tip = dis ? '内容不是合法 ' + f.toUpperCase() + '，不可美化（BR-M07）' : '切换到 ' + lb + ' 显示';
      return '<button type="button" class="seg-btn' + (o.format === f ? ' active' : '') + '" data-act="fmt" data-scope="' + o.scope + '" data-fmt="' + f + '"' + (dis ? ' disabled' : '') + ' title="' + esc(tip) + '">' + lb + '</button>';
    }).join('');
    let body;
    if (o.isNull) {
      body = '<div class="viewer-null"><i>null</i><span class="muted">' + esc(o.nullHint || '') + '</span></div>';
    } else if (!o.rendered) {
      body = '<div class="viewer-loading">' + icon('refresh', 'spin') + ' 正在渲染…</div>';
    } else {
      let inner = '';
      if (o.rendered.unavailableReason) inner += '<div class="viewer-note">' + icon('warning') + ' ' + esc(o.rendered.unavailableReason) + '</div>';
      if (o.rendered.truncated) {
        inner += '<div class="banner warn sm">' + icon('warning') + ' 内容大小 ' + KM.fmtBytes(o.rendered.totalBytes) + '，超过单条显示上限 ' + (KM.state.settings.detailRenderLimitBytes / 1048576) + ' MiB，已截断显示（设置中可调至 16 MiB）' +
          (o.scope === 'value' ? ' <button type="button" class="btn sm" data-act="save" data-scope="value">' + icon('save') + ' 保存原始字节</button>' : '') + '</div>';
      }
      inner += o.rendered.content === ''
        ? '<div class="viewer-null"><span class="muted">（空字节串，0 字节）</span></div>'
        : '<pre class="viewer-pre">' + esc(o.rendered.content) + '</pre>';
      body = inner;
    }
    return '<div class="viewer-head">' +
        '<span class="viewer-label">' + esc(o.label) + '</span>' +
        '<span class="seg" role="group" aria-label="' + esc(o.label) + ' 显示格式">' + seg + '</span>' +
        '<span class="viewer-actions"><button type="button" class="btn sm" data-act="save" data-scope="' + o.scope + '"' + (o.isNull ? ' disabled' : '') + '>' + icon('save') + ' 保存' + (o.scope === 'header' ? ' Header' : ' ' + esc(o.label)) + '</button></span>' +
      '</div>' +
      '<div class="viewer-body">' + body + '</div>';
  }

  function detailHtml(tab) {
    const st = tab.state;
    if (st.selectedIndex == null || !st.rows[st.selectedIndex]) {
      return '<div class="detail-empty">' + icon('topic') + '<span>选择一条消息查看详情：元数据、Key / Value 查看器（Text / Hex / JSON / XML）与 Headers</span></div>';
    }
    const index = st.selectedIndex;
    const row = st.rows[index];
    const d = st.detail;
    if (!d || d.index !== index || d.loading) {
      return '<div class="detail-meta"><span class="detail-title">消息详情</span>' +
        '<span class="meta-item">Partition <b>' + row.partition + '</b></span>' +
        '<span class="meta-item">Offset <b class="mono">' + esc(row.offset) + '</b></span>' +
        '<span class="meta-item">' + tsTypeLabel(row.timestampType) + ' <span class="mono">' + esc(KM.fmtTs(row.timestampMs)) + '</span></span>' +
        '<span class="meta-item">Key ' + (row.key.isNull ? 'null' : KM.fmtBytes(row.key.length)) + '</span>' +
        '<span class="meta-item">Value ' + (row.value.isNull ? 'null' : KM.fmtBytes(row.value.length)) + '</span>' +
        '<span class="meta-item">Headers ' + row.headers.length + '</span></div>' +
        '<div class="detail-loading">' + icon('refresh', 'spin') + ' 正在渲染字段（message_render）…</div>';
    }
    const meta = '<div class="detail-meta"><span class="detail-title">消息详情</span>' +
      '<span class="meta-item">Partition <b>' + row.partition + '</b></span>' +
      '<span class="meta-item">Offset <b class="mono">' + esc(row.offset) + '</b></span>' +
      '<span class="meta-item">' + tsTypeLabel(row.timestampType) + ' <span class="mono">' + esc(KM.fmtTs(row.timestampMs)) + '</span></span>' +
      '<span class="meta-item">Key ' + (row.key.isNull ? 'null' : (d.key.rendered ? KM.fmtBytes(d.key.rendered.totalBytes) : '-')) + '</span>' +
      '<span class="meta-item">Value ' + (row.value.isNull ? 'null' : (d.value.rendered ? KM.fmtBytes(d.value.rendered.totalBytes) : '-')) + '</span>' +
      '<span class="meta-item">Headers ' + row.headers.length + '</span></div>';
    const keyV = viewerHtml({ scope: 'key', label: 'Key', format: d.key.format, rendered: d.key.rendered, isNull: row.key.isNull, nullHint: '空值（key 为 null，无字节内容）' });
    const valV = viewerHtml({ scope: 'value', label: 'Value', format: d.value.format, rendered: d.value.rendered, isNull: row.value.isNull, nullHint: '墓碑消息：value 为 null，无字节内容（BR-M04）' });
    let chips;
    if (!row.headers.length) chips = '<span class="muted">无 Headers</span>';
    else {
      chips = row.headers.map((h, i) => {
        const sel = d.headerIndex === i;
        const v = h.value.isNull ? '<i>null</i>' : esc(shorten(h.value.preview, 60));
        return '<button type="button" class="hchip' + (sel ? ' selected' : '') + '" data-act="header" data-index="' + i + '"><span class="hk">' + esc(h.key) + '</span><span class="hsep">:</span><span class="hv mono">' + v + '</span></button>';
      }).join('');
    }
    let headerViewer = '';
    if (d.headerIndex != null && row.headers[d.headerIndex]) {
      const h = row.headers[d.headerIndex];
      headerViewer = '<div class="header-viewer">' + viewerHtml({
        scope: 'header', label: 'Header「' + h.key + '」', format: d.headerFormat, rendered: d.headerRendered,
        isNull: h.value.isNull, nullHint: '该 Header 的值为 null（无字节内容）',
      }) + '</div>';
    }
    return meta +
      '<div class="viewer-grid">' +
        '<div class="viewer">' + keyV + '</div>' +
        '<div class="viewer">' + valV + '</div>' +
      '</div>' +
      '<div class="headers-sec">' +
        '<div class="headers-head"><b>Headers</b><span class="muted">（' + row.headers.length + '）' + (row.headers.length ? ' · 点击 Header 选中后可在下方切换格式 / 保存该 Header 值' : '') + '</span></div>' +
        '<div class="header-chips">' + chips + '</div>' + headerViewer +
      '</div>';
  }

  // ---------------------------------------------------------------------------
  // 局部重绘（不重建 toolbar 输入控件，保持输入焦点）
  // ---------------------------------------------------------------------------
  function repaint(tab) {
    const root = document.getElementById('dv-root');
    if (!root) return;
    const st = tab.state;
    const pull = root.querySelector('#dv-pull');
    if (pull) {
      pull.disabled = !!st.loading;
      pull.innerHTML = st.loading ? icon('refresh', 'spin') + ' 拉取中…' : icon('play') + ' 拉取';
    }
    const cancel = root.querySelector('#dv-cancel');
    if (cancel) cancel.disabled = !st.loading;

    const qEl = root.querySelector('#dv-query');
    if (qEl) qEl.classList.toggle('invalid', !!(st.filter && st.filter.filterError));

    const ie = root.querySelector('#dv-input-error');
    if (ie) {
      if (st.inputError) { ie.textContent = st.inputError; ie.classList.remove('hidden'); }
      else ie.classList.add('hidden');
    }
    const fe = root.querySelector('#dv-filter-error');
    if (fe) {
      if (st.filter.filterError) {
        fe.innerHTML = icon('warning') + ' ' + esc(st.filter.filterError.message) + ' · 过滤未应用，列表保持上次有效结果' + (st.filter.filterError.hint ? '（' + esc(st.filter.filterError.hint) + '）' : '');
        fe.classList.remove('hidden');
      } else fe.classList.add('hidden');
    }
    const cnt = root.querySelector('#dv-count');
    if (cnt) cnt.textContent = countText(st);
    const sum = root.querySelector('#dv-summary');
    if (sum) sum.innerHTML = summaryText(tab);
    const nn = root.querySelector('#dv-notices');
    if (nn) nn.innerHTML = noticesHtml(tab);
    const ll = root.querySelector('#dv-list');
    if (ll) ll.innerHTML = listHtml(tab);
    const dd = root.querySelector('#dv-detail');
    if (dd) dd.innerHTML = detailHtml(tab);
  }

  // 供外部（如发送完成后）触发重绘
  function repaintIfActive(tab) { repaint(tab); }
  function refresh(tab) { doFetch(tab); }

  const def = {
    init,
    onOpen,
    onParams,
    onClose,
    render,
    bind,
    repaint: repaintIfActive,
    refresh,
  };
  KM.Views['topic-data'] = def;
  KM.Views['partition-data'] = def;
  KM.dataViewInternals = { selectRow, doFetch, displayPreview };
})();
