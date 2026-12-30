/*
 * Kafka Monitor 交互原型 · UI 核心（页面外壳 P-01：标题栏 / 工具栏 / Clusters 树 / 标签页 / 状态栏 / 弹窗与 Toast / 路由）
 * 纯原生 JS + 模板字符串，无框架依赖；消息内容一律经 esc() 转义后渲染（等宽纯文本）。
 */
(function () {
  'use strict';

  const A = window.KmMockApi;
  const Views = {};
  const state = {
    settings: null,
    info: null,
    connections: [],          // ConnectionSummary[]
    connDetails: {},          // ConnectionDetail（含 tls 等非敏感字段）
    connStatus: {},           // id -> { status: 'disconnected'|'connecting'|'connected'|'failed', error? }
    connInfo: {},             // id -> ClusterInfo
    clusters: {},             // id -> { brokers, topics, groups, partitions:{}, props:{}, prefs:{}, groupDetails:{} }
    tabs: [],
    activeTabId: null,
    expanded: new Set(),
    treeLoading: new Set(),
    treeLoaded: new Set(),
    bgTasks: new Map(),
    sidebarWidth: 280,
  };
  let tabSeq = 0;
  let modalSeq = 0;
  const modalStack = [];

  // ---------------------------------------------------------------------------
  // 基础工具
  // ---------------------------------------------------------------------------
  const ESC_MAP = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ESC_MAP[c]); }
  function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
  function uuid() {
    if (window.crypto && crypto.randomUUID) return crypto.randomUUID();
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
    });
  }
  function pad(n, w) { return String(n).padStart(w || 2, '0'); }
  function fmtInt(n) {
    const s = String(n);
    if (!/^-?\d+$/.test(s)) return s;
    return s.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  }
  function fmtBytes(n) {
    if (n == null) return '-';
    if (n < 1024) return n + ' B';
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KiB';
    return (n / (1024 * 1024)).toFixed(2) + ' MiB';
  }
  function fmtTs(ms) {
    const d = new Date(ms);
    const f = state.settings ? state.settings.timestampFormat : 'yyyy-MM-dd HH:mm:ss.SSS';
    if (f === 'iso') return d.toISOString();
    if (f === 'HH:mm:ss.SSS') return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()) + '.' + pad(d.getMilliseconds(), 3);
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()) + '.' + pad(d.getMilliseconds(), 3);
  }
  function hexOfText(text) {
    const bytes = new TextEncoder().encode(String(text == null ? '' : text));
    const out = [];
    for (let i = 0; i < bytes.length; i++) out.push(bytes[i].toString(16).padStart(2, '0').toUpperCase());
    return out.join(' ');
  }

  // 线性图标（stroke 风格，无第三方依赖）
  const ICONS = {
    plus: '<path d="M8 3v10M3 8h10"/>',
    refresh: '<path d="M13.5 8a5.5 5.5 0 1 1-1.6-3.9"/><path d="M13.5 2.5v2.8h-2.8"/>',
    gear: '<circle cx="8" cy="8" r="2.2"/><path d="M8 1.5v2M8 12.5v2M1.5 8h2M12.5 8h2M3.4 3.4l1.4 1.4M11.2 11.2l1.4 1.4M12.6 3.4l-1.4 1.4M4.8 11.2l-1.4 1.4"/>',
    chevron: '<path d="M6 4l4 4-4 4"/>',
    folder: '<path d="M2 4.5h4l1.2 1.5H14v6.5H2z"/>',
    server: '<rect x="2" y="2.5" width="12" height="4.5" rx="1"/><rect x="2" y="9" width="12" height="4.5" rx="1"/><path d="M4.5 4.8h.01M4.5 11.3h.01"/>',
    topic: '<path d="M3 4h10M3 8h10M3 12h10"/><path d="M1.5 4h.01M1.5 8h.01M1.5 12h.01"/>',
    partition: '<circle cx="8" cy="8" r="5.5"/><path d="M8 2.5V8l4 2.5"/>',
    users: '<circle cx="6" cy="5.5" r="2.2"/><path d="M2 13c.4-2.2 2-3.5 4-3.5s3.6 1.3 4 3.5"/><path d="M10.5 3.6a2 2 0 0 1 0 3.8M11.5 9.6c1.3.3 2.3 1.3 2.7 3"/>',
    edit: '<path d="M3 13l1-3 7-7 2 2-7 7z"/><path d="M10 4l2 2"/>',
    trash: '<path d="M3 4.5h10M6 4.5V3h4v1.5M4.5 4.5l.6 8.5h5.8l.6-8.5"/>',
    x: '<path d="M4 4l8 8M12 4l-8 8"/>',
    check: '<path d="M3 8.5l3 3 7-7"/>',
    warning: '<path d="M8 2.2l6 11H2z"/><path d="M8 6v3.5M8 11.4h.01"/>',
    info: '<circle cx="8" cy="8" r="6"/><path d="M8 7.2v3.6M8 5h.01"/>',
    search: '<circle cx="7" cy="7" r="4.4"/><path d="M10.4 10.4L14 14"/>',
    save: '<path d="M8 2.5v7M5 6.8l3 3 3-3M3 13.5h10"/>',
    send: '<path d="M2 8l11.5-5.5L10.5 14l-2.4-4.6z"/><path d="M8.1 9.4L13.5 2.5"/>',
    play: '<path d="M5 3.2l7.5 4.8L5 12.8z"/>',
    stop: '<rect x="4" y="4" width="8" height="8" rx="1"/>',
    lock: '<rect x="3.5" y="7" width="9" height="6.5" rx="1"/><path d="M5.5 7V5.5a2.5 2.5 0 0 1 5 0V7"/>',
    home: '<path d="M2.5 7.5L8 2.5l5.5 5"/><path d="M4 7v6.5h8V7"/>',
    file: '<path d="M4 2h5l3 3v9H4z"/><path d="M9 2v3h3"/>',
    help: '<circle cx="8" cy="8" r="6"/><path d="M6.2 6.2a1.9 1.9 0 1 1 3.2 1.4c-.7.5-1.4 1-1.4 2M8 11.6h.01"/>',
    list: '<path d="M5 4h8M5 8h8M5 12h8M2 4h.01M2 8h.01M2 12h.01"/>',
  };
  function icon(name, cls) {
    return '<svg class="ico ' + (cls || '') + '" viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + (ICONS[name] || '') + '</svg>';
  }

  // ---------------------------------------------------------------------------
  // Toast / Modal / Confirm / Context Menu
  // ---------------------------------------------------------------------------
  const TOAST_ICON = { info: 'info', success: 'check', error: 'warning', warn: 'warning' };
  function toast(message, kind) {
    kind = kind || 'info';
    const root = document.getElementById('toasts');
    const el = document.createElement('div');
    el.className = 'toast ' + kind;
    el.setAttribute('role', 'status');
    el.innerHTML = icon(TOAST_ICON[kind] || 'info') + '<span class="toast-msg">' + esc(message) + '</span>';
    root.appendChild(el);
    setTimeout(() => { el.classList.add('leaving'); setTimeout(() => el.remove(), 180); }, 4200);
  }

  function openModal(opts) {
    const overlay = document.createElement('div');
    overlay.className = 'overlay';
    const titleId = 'mt' + (++modalSeq);
    overlay.innerHTML =
      '<div class="dialog ' + (opts.className || '') + '" role="dialog" aria-modal="true" aria-labelledby="' + titleId + '" style="width:' + (opts.width || 560) + 'px">' +
        '<div class="dialog-head"><h2 id="' + titleId + '">' + esc(opts.title) + '</h2>' +
        (opts.closable === false ? '' : '<button type="button" class="btn icon ghost" data-modal-x aria-label="关闭">' + icon('x') + '</button>') +
        '</div>' +
        '<div class="dialog-body">' + (opts.bodyHtml || '') + '</div>' +
        (opts.footerHtml != null ? '<div class="dialog-foot">' + opts.footerHtml + '</div>' : '') +
      '</div>';
    document.getElementById('modal-root').appendChild(overlay);
    const entry = { overlay, opts, close: null };
    const close = (reason) => {
      if (!overlay.isConnected) return;
      if (opts.beforeClose && opts.beforeClose(reason) === false) return;
      overlay.remove();
      const i = modalStack.indexOf(entry);
      if (i >= 0) modalStack.splice(i, 1);
      if (opts.onClose) opts.onClose(reason);
    };
    entry.close = close;
    modalStack.push(entry);
    overlay.addEventListener('mousedown', (e) => { if (e.target === overlay && opts.backdropClose !== false) close('backdrop'); });
    const xBtn = overlay.querySelector('[data-modal-x]');
    if (xBtn) xBtn.addEventListener('click', () => close('x'));
    if (opts.onMount) opts.onMount(overlay.querySelector('.dialog'), close, overlay);
    const first = overlay.querySelector('[autofocus], .dialog-body input:not([type=checkbox]):not([disabled]), .dialog-body textarea:not([disabled]), .dialog-body select:not([disabled])');
    if (first) { try { first.focus(); } catch (e) { /* ignore */ } }
    return entry;
  }

  function confirmDialog(opts) {
    return new Promise((resolve) => {
      let result = false;
      openModal({
        title: opts.title,
        width: opts.width || 460,
        bodyHtml: '<div class="confirm-body">' + (opts.messageHtml || esc(opts.message || '')) + '</div>',
        footerHtml:
          '<button type="button" class="btn" data-cancel>' + esc(opts.cancelText || '取消') + '</button>' +
          '<button type="button" class="btn ' + (opts.danger ? 'danger solid' : 'primary') + '" data-ok>' + esc(opts.confirmText || '确定') + '</button>',
        onMount(dialog, close) {
          dialog.querySelector('[data-cancel]').addEventListener('click', () => { result = false; close('cancel'); });
          dialog.querySelector('[data-ok]').addEventListener('click', () => { result = true; close('ok'); });
        },
        onClose() { resolve(result); },
      });
    });
  }

  let ctxCleanup = null;
  function closeContextMenu() {
    const menu = document.getElementById('ctx-menu');
    menu.hidden = true;
    if (ctxCleanup) { ctxCleanup(); ctxCleanup = null; }
  }
  function openContextMenu(ev, items) {
    ev.preventDefault();
    closeContextMenu();
    const menu = document.getElementById('ctx-menu');
    menu.innerHTML = items.map((it, i) => {
      if (it === '-') return '<div class="ctx-sep"></div>';
      return '<button type="button" class="ctx-item' + (it.danger ? ' danger' : '') + '" data-i="' + i + '"' + (it.disabled ? ' disabled' : '') + '>' + icon(it.icon || 'chevron') + '<span>' + esc(it.label) + '</span></button>';
    }).join('');
    menu.hidden = false;
    const w = menu.offsetWidth || 190;
    const h = menu.offsetHeight || 200;
    menu.style.left = Math.min(ev.clientX, window.innerWidth - w - 6) + 'px';
    menu.style.top = Math.min(ev.clientY, window.innerHeight - h - 6) + 'px';
    const onClick = (e) => {
      const b = e.target.closest('.ctx-item');
      if (!b || b.disabled) return;
      const it = items[Number(b.dataset.i)];
      closeContextMenu();
      if (it && it.action) it.action();
    };
    const onDown = (e) => { if (!menu.contains(e.target)) closeContextMenu(); };
    const onKey = (e) => { if (e.key === 'Escape') closeContextMenu(); };
    menu.addEventListener('click', onClick);
    window.addEventListener('mousedown', onDown, true);
    window.addEventListener('keydown', onKey);
    window.addEventListener('blur', closeContextMenu);
    ctxCleanup = () => {
      menu.removeEventListener('click', onClick);
      window.removeEventListener('mousedown', onDown, true);
      window.removeEventListener('keydown', onKey);
      window.removeEventListener('blur', closeContextMenu);
    };
  }

  // ---------------------------------------------------------------------------
  // 连接状态与集群缓存
  // ---------------------------------------------------------------------------
  function connById(id) { return state.connections.find((c) => c.id === id); }
  function connName(id) { const c = connById(id); return c ? c.name : id; }
  function connStatus(id) { return state.connStatus[id] || { status: 'disconnected' }; }
  function isConnected(id) { return connStatus(id).status === 'connected'; }
  function insecureTls(id) {
    const d = state.connDetails[id];
    const prot = d && d.securityProtocol;
    return !!d && (prot === 'SSL' || prot === 'SASL_SSL') && d.tls && d.tls.verifyHostname === false;
  }
  function clusterCache(connId, create) {
    if (!state.clusters[connId] && create) {
      state.clusters[connId] = { brokers: null, topics: null, groups: null, partitions: {}, props: {}, prefs: {}, groupDetails: {} };
    }
    return state.clusters[connId];
  }

  function ensureBrokers(connId, force) {
    const c = clusterCache(connId, true);
    if (c.brokers && !force) return Promise.resolve(c.brokers);
    return A.cluster_brokers(connId).then((r) => { c.brokers = r; return r; });
  }
  function ensureTopics(connId, force) {
    const c = clusterCache(connId, true);
    if (c.topics && !force) return Promise.resolve(c.topics);
    return A.topics_list(connId).then((r) => { c.topics = r; return r; });
  }
  function ensureGroups(connId, force) {
    const c = clusterCache(connId, true);
    if (c.groups && !force) return Promise.resolve(c.groups);
    return A.groups_list(connId).then((r) => { c.groups = r; return r; });
  }
  function ensurePartitions(connId, topic, force) {
    const c = clusterCache(connId, true);
    if (c.partitions[topic] && !force) return Promise.resolve(c.partitions[topic]);
    return A.topic_partitions(connId, topic).then((r) => { c.partitions[topic] = r; return r; });
  }
  function ensureProps(connId, topic, force) {
    const c = clusterCache(connId, true);
    if (c.props[topic] && !force) return Promise.resolve(c.props[topic]);
    return A.topic_properties(connId, topic).then((r) => { c.props[topic] = r; return r; });
  }
  function ensurePrefs(connId, topic, force) {
    const c = clusterCache(connId, true);
    if (c.prefs[topic] && !force) return Promise.resolve(c.prefs[topic]);
    return A.topic_prefs_get(connId, topic).then((r) => { c.prefs[topic] = r; return r; });
  }
  function setPrefs(connId, topic, prefs) {
    const c = clusterCache(connId, true);
    c.prefs[topic] = prefs;
    if (c.props[topic]) { /* 属性里不含 prefs，无需同步 */ }
  }

  async function connect(connId, opts) {
    opts = opts || {};
    const st = state.connStatus[connId] || (state.connStatus[connId] = { status: 'disconnected' });
    if (st.status === 'connecting' || st.status === 'connected') return;
    st.status = 'connecting';
    st.error = null;
    renderTree();
    renderStatusbar();
    try {
      const info = await A.cluster_connect(connId);
      state.connInfo[connId] = info;
      clusterCache(connId, true);
      state.connStatus[connId] = { status: 'connected' };
      if (!opts.silent) toast('已连接「' + connName(connId) + '」：' + info.brokerCount + ' 个 Broker', 'success');
      renderTree();
      renderStatusbar();
      // 预取元数据用于树计数与状态栏（各自懒加载语义由展开时的"加载中"占位模拟）
      Promise.allSettled([ensureBrokers(connId), ensureTopics(connId), ensureGroups(connId)]).then(() => {
        renderTree();
        renderStatusbar();
        const tab = activeTab();
        if (tab && tab.connId === connId && tab.kind === 'topics-list') Views['topics-list'].refresh(tab);
        if (tab && tab.connId === connId && tab.kind === 'groups-list') Views['groups-list'].refresh(tab);
        if (tab && tab.connId === connId && tab.kind === 'brokers-list') Views['brokers-list'].refresh(tab);
      });
    } catch (e) {
      state.connStatus[connId] = { status: 'failed', error: e };
      renderTree();
      renderStatusbar();
      if (!opts.silent) toast('连接失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  async function disconnect(connId) {
    if (!isConnected(connId)) return;
    try { await A.cluster_disconnect(connId); } catch (e) { /* ignore for prototype */ }
    state.connStatus[connId] = { status: 'disconnected' };
    renderTree();
    renderStatusbar();
    toast('已断开「' + connName(connId) + '」（连接配置保留）');
  }

  async function editConnection(connId) {
    let detail;
    try {
      detail = state.connDetails[connId] || await A.connection_get(connId);
      state.connDetails[connId] = detail;
    } catch (e) { toast(e.message || '读取连接失败', 'error'); return; }
    KM.openConnectionDialog(detail);
  }

  async function deleteConnection(connId) {
    const c = connById(connId);
    if (!c) return;
    const ok = await confirmDialog({
      title: '删除连接',
      messageHtml: '删除连接「<b>' + esc(c.name) + '</b>」？<br><br>将同时删除本地配置、操作系统凭据库中的凭据与 Topic 偏好，<b>不影响集群</b>。已连接的将先断开（BR-C09）。',
      confirmText: '删除连接',
      danger: true,
    });
    if (!ok) return;
    try {
      if (isConnected(connId)) await A.cluster_disconnect(connId);
      await A.connection_delete(connId);
      // 关闭该连接的标签页并释放数据集
      state.tabs.filter((t) => t.connId === connId).slice().forEach((t) => closeTab(t.id, true));
      delete state.connStatus[connId];
      delete state.connDetails[connId];
      delete state.connInfo[connId];
      delete state.clusters[connId];
      state.connections = await A.connections_list();
      renderAll();
      toast('连接「' + c.name + '」已删除', 'success');
    } catch (e) {
      toast('删除失败：' + (e && e.message ? e.message : e), 'error');
    }
  }

  // ---------------------------------------------------------------------------
  // 标签页
  // ---------------------------------------------------------------------------
  const HOME_SPEC = { connId: null, kind: 'home', subject: '', partition: null };
  function tabKey(spec) {
    return [spec.connId || '-', spec.kind, spec.subject || '', spec.partition == null ? '' : spec.partition].join(':');
  }
  function titleFor(tab) {
    const cn = tab.connId ? connName(tab.connId) : '';
    switch (tab.kind) {
      case 'home': return '开始';
      case 'topics-list': return 'Topics · ' + cn;
      case 'brokers-list': return 'Brokers · ' + cn;
      case 'groups-list': return 'Consumer Groups · ' + cn;
      case 'topic-data': return tab.subject + ' · Data';
      case 'partition-data': return tab.subject + ' / ' + tab.partition + ' · Data';
      case 'topic-properties': return tab.subject + ' · Properties';
      case 'group-detail': return tab.subject;
      default: return '页面';
    }
  }
  function makeTab(spec) {
    const def = Views[spec.kind] || {};
    const tab = {
      id: 't' + (++tabSeq),
      key: tabKey(spec),
      connId: spec.connId || null,
      kind: spec.kind,
      subject: spec.subject || '',
      partition: spec.partition == null ? null : spec.partition,
      closable: spec.kind !== 'home',
    };
    tab.title = titleFor(tab);
    tab.state = def.init ? def.init(tab, spec.params || {}) : {};
    return tab;
  }
  function activeTab() { return state.tabs.find((t) => t.id === state.activeTabId) || null; }
  function openTab(spec) {
    const key = tabKey({ connId: spec.connId, kind: spec.kind, subject: spec.subject || '', partition: spec.partition == null ? null : spec.partition });
    let tab = state.tabs.find((t) => t.key === key);
    const params = spec.params || {};
    if (tab) {
      const def = Views[tab.kind] || {};
      if (def.onParams && Object.keys(params).length) def.onParams(tab, params);
      activateTab(tab.id);
    } else {
      tab = makeTab(spec);
      state.tabs.push(tab);
      activateTab(tab.id);
      const def = Views[tab.kind] || {};
      if (def.onOpen) def.onOpen(tab);
    }
    return tab;
  }
  function activateTab(id) {
    state.activeTabId = id;
    renderTabs();
    renderWorkspace();
    renderStatusbar();
  }
  function closeTab(id, silent) {
    const idx = state.tabs.findIndex((t) => t.id === id);
    if (idx < 0) return;
    const tab = state.tabs[idx];
    const def = Views[tab.kind] || {};
    if (def.onClose) def.onClose(tab);
    state.tabs.splice(idx, 1);
    if (state.activeTabId === id) {
      const next = state.tabs[Math.min(idx, state.tabs.length - 1)] || null;
      state.activeTabId = next ? next.id : null;
    }
    if (!silent) { renderTabs(); renderWorkspace(); renderStatusbar(); }
  }

  function renderTabs() {
    const el = document.getElementById('tabbar');
    el.innerHTML = state.tabs.map((t) =>
      '<div class="tab' + (t.id === state.activeTabId ? ' active' : '') + '" role="tab" aria-selected="' + (t.id === state.activeTabId) + '" data-tab="' + t.id + '" title="' + esc(t.title) + '">' +
        '<span class="tab-title">' + esc(t.title) + '</span>' +
        (t.closable ? '<button type="button" class="tab-x" data-tab-close="' + t.id + '" aria-label="关闭标签 ' + esc(t.title) + '">' + icon('x') + '</button>' : '') +
      '</div>'
    ).join('') + '<div class="tabbar-fill"></div>';
  }

  function renderWorkspace() {
    const ws = document.getElementById('workspace');
    const tab = activeTab();
    if (!tab) {
      ws.innerHTML =
        '<div class="ws-empty">' +
          '<div class="ws-empty-ico">' + icon('topic') + '</div>' +
          '<h2>尚未打开任何页面</h2>' +
          '<p>新建连接或从左侧 Clusters 树打开 Topic / 消费组页面；也可以回到开始页查看评审导航。</p>' +
          '<div class="ws-empty-actions"><button type="button" class="btn primary" data-ws-act="new-conn">' + icon('plus') + ' 新建连接</button>' +
          '<button type="button" class="btn" data-ws-act="home">' + icon('home') + ' 打开开始页</button></div>' +
        '</div>';
      ws.querySelector('[data-ws-act="new-conn"]').addEventListener('click', () => KM.openConnectionDialog());
      ws.querySelector('[data-ws-act="home"]').addEventListener('click', () => openHome());
      return;
    }
    const def = Views[tab.kind];
    if (!def) { ws.innerHTML = '<div class="ws-empty"><h2>未实现的页面：' + esc(tab.kind) + '</h2></div>'; return; }
    ws.innerHTML = def.render(tab);
    if (def.bind) def.bind(tab, ws);
    if (def.afterRender) def.afterRender(tab, ws);
  }
  function openHome() {
    const tab = state.tabs.find((t) => t.kind === 'home') || openTab(HOME_SPEC);
    if (tab) activateTab(tab.id);
  }
  function refreshTab(tab) {
    if (!tab) return;
    const def = Views[tab.kind] || {};
    if (def.refresh) def.refresh(tab);
    else { renderTree(); renderWorkspace(); }
  }

  // ---------------------------------------------------------------------------
  // 工具栏 / 状态栏
  // ---------------------------------------------------------------------------
  function renderToolbar() {
    document.getElementById('toolbar').innerHTML =
      '<div class="toolbar-left">' +
        '<button type="button" class="btn primary" data-tb="new-conn">' + icon('plus') + ' 新建连接</button>' +
        '<button type="button" class="btn" data-tb="refresh" title="刷新当前页面与树（F5）">' + icon('refresh') + ' 刷新</button>' +
      '</div>' +
      '<div class="toolbar-right">' +
        '<button type="button" class="btn ghost" data-tb="guide">' + icon('help') + ' 演示指南</button>' +
        '<button type="button" class="btn" data-tb="settings">' + icon('gear') + ' 设置</button>' +
      '</div>';
  }
  function renderStatusbar() {
    const el = document.getElementById('statusbar');
    const tab = activeTab();
    const id = tab && tab.connId;
    let left = '';
    if (id) {
      const c = connById(id);
      const st = connStatus(id);
      const nm = esc(c ? c.name : id);
      if (st.status === 'disconnected') left = '<span class="sb-dot disconnected"></span><span class="sb-text">' + nm + ' · 已断开</span>';
      else if (st.status === 'connecting') left = '<span class="sb-dot connecting"></span><span class="sb-text">' + nm + ' · 连接中…</span>';
      else if (st.status === 'failed') left = '<span class="sb-dot failed"></span><span class="sb-text">' + nm + ' · 连接失败：' + esc(st.error ? st.error.message : '') + '</span>';
      else {
        const cl = state.clusters[id] || {};
        const b = cl.brokers ? cl.brokers.length : (state.connInfo[id] ? state.connInfo[id].brokerCount : '-');
        const tCount = cl.topics ? cl.topics.filter((x) => !x.internal || state.settings.showInternalTopics).length : '-';
        const gCount = cl.groups ? cl.groups.length : '-';
        left = '<span class="sb-dot connected"></span><span class="sb-text">' + nm + ' · ' + b + ' Brokers · ' + tCount + ' Topics · ' + gCount + ' Consumer Groups</span>';
      }
    } else {
      const connected = state.connections.filter((c) => isConnected(c.id));
      if (!connected.length) left = '<span class="sb-dot disconnected"></span><span class="sb-text">未连接任何集群</span>';
      else left = '<span class="sb-dot connected"></span><span class="sb-text">已连接 ' + connected.length + ' 个集群：' + connected.map((c) => esc(c.name)).join('、') + '</span>';
    }
    let tasks = '<span class="sb-muted">后台任务：无</span>';
    if (state.bgTasks.size) {
      const arr = [];
      state.bgTasks.forEach((t, jobId) => {
        arr.push('<span class="sb-task">' + icon('refresh', 'spin') + esc(t.label) + ' <button type="button" class="link-btn" data-sb-cancel="' + esc(jobId) + '">取消</button></span>');
      });
      tasks = '<span class="sb-tasks">后台任务：' + arr.join(' ') + '</span>';
    }
    el.innerHTML =
      '<div class="sb-left">' + left + '</div>' +
      '<div class="sb-right">' + tasks + '<span class="sb-chip">原型 · 模拟数据 · 非真实 Kafka 连接</span></div>';
  }
  function registerTask(jobId, label, cancelFn) {
    state.bgTasks.set(jobId, { label, cancel: cancelFn });
    renderStatusbar();
  }
  function unregisterTask(jobId) {
    state.bgTasks.delete(jobId);
    renderStatusbar();
  }

  // ---------------------------------------------------------------------------
  // Clusters 树（P-01 / 02 §5.2 树节点模型）
  // ---------------------------------------------------------------------------
  function groupStateClass(st) {
    if (st === 'Stable') return 'connected';
    if (st === 'Empty' || st === 'Dead') return 'disconnected';
    return 'connecting';
  }
  function treeLoadingRow() { return '<div class="tree-loading">' + icon('refresh', 'spin') + ' 加载中…</div>'; }
  function treeNoteRow(text) { return '<div class="tree-note">' + esc(text) + '</div>'; }

  function renderTree() {
    const el = document.getElementById('tree');
    if (!state.connections.length) {
      el.innerHTML = '<div class="tree-empty">还没有连接。<br><button type="button" class="btn sm primary" data-tree-act="new-conn">' + icon('plus') + ' 新建连接</button></div>';
      return;
    }
    el.innerHTML = state.connections.map(renderConnNode).join('');
  }

  function renderConnNode(c) {
    const st = connStatus(c.id);
    const exp = state.expanded.has('conn:' + c.id);
    let html =
      '<div class="tree-row conn-row' + (exp ? ' expanded' : '') + '" data-node="conn" data-id="' + c.id + '" role="treeitem" aria-expanded="' + exp + '" title="' + esc(c.bootstrapServers) + '">' +
        '<span class="tree-caret' + (exp ? ' open' : '') + '" data-caret="conn:' + c.id + '">' + icon('chevron') + '</span>' +
        '<span class="status-dot ' + st.status + '" title="' + esc(st.status === 'failed' && st.error ? st.error.message : '状态：' + st.status) + '"></span>' +
        '<span class="tree-label">' + esc(c.name) + '</span>' +
        (c.securityProtocol !== 'PLAINTEXT' ? '<span class="mini-badge">' + esc(c.securityProtocol) + '</span>' : '') +
        (insecureTls(c.id) ? '<span class="warn-badge" title="不安全 TLS：已关闭主机名校验（BR-C05）">' + icon('warning') + '</span>' : '') +
        '<span class="tree-actions">' +
          (st.status === 'disconnected' ? '<button type="button" class="link-btn" data-tree-act="connect" data-id="' + c.id + '">连接</button>' : '') +
          (st.status === 'failed' ? '<button type="button" class="link-btn" data-tree-act="connect" data-id="' + c.id + '">重试</button>' : '') +
          (st.status === 'connected' ? '<button type="button" class="link-btn" data-tree-act="disconnect" data-id="' + c.id + '">断开</button>' : '') +
          '<button type="button" class="icon-btn" title="编辑连接" data-tree-act="edit" data-id="' + c.id + '">' + icon('edit') + '</button>' +
          '<button type="button" class="icon-btn" title="删除连接" data-tree-act="delete" data-id="' + c.id + '">' + icon('trash') + '</button>' +
        '</span>' +
      '</div>';

    if (!exp) return html;

    let children = '';
    if (st.status === 'connecting') {
      children = treeNoteRow('正在连接…');
    } else if (st.status === 'failed') {
      const msg = st.error ? st.error.message : '连接失败';
      children =
        '<div class="tree-err" title="' + esc(msg) + '">' +
          '<span class="tree-err-msg">' + icon('warning') + ' ' + esc(msg) + '</span>' +
          '<span class="tree-err-actions">' +
            '<button type="button" class="link-btn" data-tree-act="connect" data-id="' + c.id + '">重试</button>' +
            '<button type="button" class="link-btn" data-tree-act="edit" data-id="' + c.id + '">编辑连接</button>' +
          '</span>' +
        '</div>';
    } else if (st.status === 'connected') {
      children = renderBrokersFolder(c) + renderTopicsFolder(c) + renderGroupsFolder(c);
    } else {
      children = treeNoteRow('点击「连接」以浏览集群资源（默认不自动重连，BR-C10）');
    }
    return html + '<div class="tree-children">' + children + '</div>';
  }

  function renderBrokersFolder(c) {
    const key = 'brokers:' + c.id;
    const exp = state.expanded.has(key);
    const cache = clusterCache(c.id, true);
    const count = cache.brokers ? ' (' + cache.brokers.length + ')' : '';
    let html =
      '<div class="tree-row node-indent-1" data-node="folder" data-folder="brokers" data-id="' + c.id + '" role="treeitem" aria-expanded="' + exp + '">' +
        '<span class="tree-caret' + (exp ? ' open' : '') + '" data-caret="' + key + '">' + icon('chevron') + '</span>' + icon('folder') +
        '<span class="tree-label">Brokers' + count + '</span>' +
      '</div>';
    if (!exp) return html;
    let kids = '';
    if (state.treeLoading.has(key)) kids = treeLoadingRow();
    else if (state.treeLoaded.has(key) && cache.brokers) {
      kids = cache.brokers.map((b) =>
        '<div class="tree-row leaf node-indent-2" data-node="broker" data-id="' + c.id + '" data-broker="' + b.id + '" role="treeitem">' +
          icon('server') + '<span class="tree-label">' + b.id + '</span><span class="tree-muted">' + esc(b.host) + ':' + b.port + (b.rack ? ' · ' + esc(b.rack) : ' · rack -') + '</span>' +
        '</div>'
      ).join('');
    }
    return html + '<div class="tree-children">' + kids + '</div>';
  }

  function visibleTopics(connId) {
    const cache = state.clusters[connId];
    if (!cache || !cache.topics) return null;
    const showInternal = state.settings.showInternalTopics;
    return cache.topics.filter((t) => showInternal || !t.internal);
  }

  function renderTopicsFolder(c) {
    const key = 'topics:' + c.id;
    const exp = state.expanded.has(key);
    const topics = visibleTopics(c.id);
    const count = topics ? ' (' + topics.length + ')' : '';
    let html =
      '<div class="tree-row node-indent-1" data-node="folder" data-folder="topics" data-id="' + c.id + '" role="treeitem" aria-expanded="' + exp + '">' +
        '<span class="tree-caret' + (exp ? ' open' : '') + '" data-caret="' + key + '">' + icon('chevron') + '</span>' + icon('folder') +
        '<span class="tree-label">Topics' + count + '</span>' +
      '</div>';
    if (!exp) return html;
    let kids = '';
    if (state.treeLoading.has(key)) kids = treeLoadingRow();
    else if (state.treeLoaded.has(key) && topics) kids = topics.map((t) => renderTopicNode(c.id, t)).join('');
    return html + '<div class="tree-children">' + kids + '</div>';
  }

  function renderTopicNode(connId, t) {
    const key = 'topic:' + connId + ':' + t.name;
    const exp = state.expanded.has(key);
    const loaded = state.treeLoaded.has('parts:' + connId + ':' + t.name);
    const cache = clusterCache(connId, true);
    const parts = cache.partitions[t.name];
    let html =
      '<div class="tree-row leaf node-indent-2" data-node="topic" data-id="' + connId + '" data-topic="' + esc(t.name) + '" role="treeitem" aria-expanded="' + exp + '" title="' + esc(t.name + ' · ' + t.partitionCount + ' 分区 · ' + t.replicationFactor + ' 副本') + '">' +
        '<span class="tree-caret' + (exp ? ' open' : '') + '" data-caret="' + key + '">' + icon('chevron') + '</span>' + icon('topic') +
        '<span class="tree-label' + (t.internal ? ' internal' : '') + '">' + esc(t.name) + '</span>' +
        (t.internal ? '<span class="mini-badge">内部</span>' : '<span class="tree-muted">' + t.partitionCount + '</span>') +
      '</div>';
    if (!exp) return html;
    let kids = '';
    if (state.treeLoading.has('parts:' + connId + ':' + t.name)) kids = treeLoadingRow();
    else if (loaded) {
      const pk = 'partsfolder:' + connId + ':' + t.name;
      const pexp = state.expanded.has(pk);
      kids +=
        '<div class="tree-row node-indent-3" data-node="partitions-folder" data-id="' + connId + '" data-topic="' + esc(t.name) + '" role="treeitem" aria-expanded="' + pexp + '">' +
          '<span class="tree-caret' + (pexp ? ' open' : '') + '" data-caret="' + pk + '">' + icon('chevron') + '</span>' + icon('folder') +
          '<span class="tree-label">Partitions' + (parts ? ' (' + parts.length + ')' : '') + '</span>' +
        '</div>';
      if (pexp && parts) {
        kids += parts.map((p) =>
          '<div class="tree-row leaf node-indent-4" data-node="partition" data-id="' + connId + '" data-topic="' + esc(t.name) + '" data-partition="' + p.partition + '" role="treeitem">' +
            icon('partition') + '<span class="tree-label">Partition ' + p.partition + '</span><span class="tree-muted">' + (p.leader == null ? 'L:-' : 'L:' + p.leader) + '</span>' +
          '</div>'
        ).join('');
      }
      kids +=
        '<div class="tree-row leaf node-indent-3" data-node="properties" data-id="' + connId + '" data-topic="' + esc(t.name) + '" role="treeitem">' + icon('file') +
          '<span class="tree-label">Properties</span>' +
        '</div>';
    }
    return html + '<div class="tree-children">' + kids + '</div>';
  }

  function renderGroupsFolder(c) {
    const key = 'groups:' + c.id;
    const exp = state.expanded.has(key);
    const cache = clusterCache(c.id, true);
    const count = cache.groups ? ' (' + cache.groups.length + ')' : '';
    let html =
      '<div class="tree-row node-indent-1" data-node="folder" data-folder="groups" data-id="' + c.id + '" role="treeitem" aria-expanded="' + exp + '">' +
        '<span class="tree-caret' + (exp ? ' open' : '') + '" data-caret="' + key + '">' + icon('chevron') + '</span>' + icon('users') +
        '<span class="tree-label">Consumer Groups' + count + '</span>' +
      '</div>';
    if (!exp) return html;
    let kids = '';
    if (state.treeLoading.has(key)) kids = treeLoadingRow();
    else if (state.treeLoaded.has(key) && cache.groups) {
      kids = cache.groups.map((g) =>
        '<div class="tree-row leaf node-indent-2" data-node="group" data-id="' + c.id + '" data-group="' + esc(g.groupId) + '" role="treeitem" title="' + esc(g.groupId + ' · ' + g.state) + '">' +
          '<span class="status-dot ' + groupStateClass(g.state) + '"></span>' + icon('users') +
          '<span class="tree-label">' + esc(g.groupId || '-') + '</span><span class="tree-muted">' + esc(g.state) + '</span>' +
        '</div>'
      ).join('');
    }
    return html + '<div class="tree-children">' + kids + '</div>';
  }

  async function lazyLoad(loadedKey, loader) {
    if (state.treeLoaded.has(loadedKey) || state.treeLoading.has(loadedKey)) return;
    state.treeLoading.add(loadedKey);
    renderTree();
    try {
      await Promise.all([loader(), sleep(230)]);
      state.treeLoaded.add(loadedKey);
    } catch (e) {
      toast('加载失败：' + (e && e.message ? e.message : e), 'error');
      state.expanded.delete(loadedKey);
    } finally {
      state.treeLoading.delete(loadedKey);
      renderTree();
    }
  }

  function toggleExpand(key) {
    if (state.expanded.has(key)) state.expanded.delete(key);
    else state.expanded.add(key);
    renderTree();
  }

  function handleTreeAction(action, connId) {
    if (action === 'new-conn') { KM.openConnectionDialog(); return; }
    if (action === 'connect') { connect(connId); return; }
    if (action === 'disconnect') { disconnect(connId); return; }
    if (action === 'edit') { editConnection(connId); return; }
    if (action === 'delete') { deleteConnection(connId); return; }
  }

  function onTreeClick(e) {
    const actEl = e.target.closest('[data-tree-act]');
    if (actEl) { e.stopPropagation(); handleTreeAction(actEl.dataset.treeAct, actEl.dataset.id); return; }
    const row = e.target.closest('[data-node]');
    if (!row) return;
    const node = row.dataset.node;
    const connId = row.dataset.id;
    const topic = row.dataset.topic || '';
    const isCaret = !!e.target.closest('.tree-caret');

    if (node === 'conn') {
      if (isCaret) { toggleExpand('conn:' + connId); return; }
      const st = connStatus(connId).status;
      if (st === 'connected') toggleExpand('conn:' + connId);
      else if (st === 'disconnected' || st === 'failed') connect(connId);
      return;
    }
    if (node === 'folder') {
      const folder = row.dataset.folder;
      const key = folder + ':' + connId;
      if (state.expanded.has(key)) { state.expanded.delete(key); renderTree(); return; }
      state.expanded.add(key);
      renderTree();
      if (folder === 'topics') lazyLoad(key, () => ensureTopics(connId));
      if (folder === 'brokers') lazyLoad(key, () => ensureBrokers(connId));
      if (folder === 'groups') lazyLoad(key, () => ensureGroups(connId));
      if (folder === 'topics') openTab({ connId, kind: 'topics-list', subject: '' });
      if (folder === 'groups') openTab({ connId, kind: 'groups-list', subject: '' });
      return;
    }
    if (node === 'broker') {
      openTab({ connId, kind: 'brokers-list', subject: '', params: { highlight: Number(row.dataset.broker) } });
      return;
    }
    if (node === 'topic') {
      if (isCaret) {
        toggleExpand('topic:' + connId + ':' + topic);
        if (state.expanded.has('topic:' + connId + ':' + topic)) lazyLoad('parts:' + connId + ':' + topic, () => ensurePartitions(connId, topic));
      } else {
        openTab({ connId, kind: 'topic-data', subject: topic });
      }
      return;
    }
    if (node === 'partitions-folder') {
      toggleExpand('partsfolder:' + connId + ':' + topic);
      return;
    }
    if (node === 'properties') { openTab({ connId, kind: 'topic-properties', subject: topic }); return; }
    if (node === 'partition') {
      openTab({ connId, kind: 'partition-data', subject: topic, partition: Number(row.dataset.partition) });
      return;
    }
    if (node === 'group') {
      openTab({ connId, kind: 'group-detail', subject: row.dataset.group });
    }
  }

  function onTreeDblClick(e) {
    const row = e.target.closest('[data-node]');
    if (!row) return;
    const { node, id } = row.dataset;
    if (node === 'conn') {
      if (isConnected(id)) disconnect(id); else if (connStatus(id).status !== 'connecting') connect(id);
    } else if (node === 'folder' && row.dataset.folder === 'brokers') {
      openTab({ connId: id, kind: 'brokers-list', subject: '' });
    }
  }

  function onTreeContextMenu(e) {
    const row = e.target.closest('[data-node]');
    if (!row) return;
    const { node, id, topic, partition, group } = row.dataset;
    const status = node === 'conn' ? connStatus(id).status : null;
    let items = [];
    let built = null;
    if (node === 'conn') {
      built = {
        connect: status !== 'connected' && status !== 'connecting' ? { label: '连接', icon: 'play', action: () => connect(id) } : null,
        disconnect: status === 'connected' ? { label: '断开', icon: 'stop', action: () => disconnect(id) } : null,
        refresh: status === 'connected' ? { label: '刷新', icon: 'refresh', action: () => refreshConnTree(id) } : null,
        edit: { label: '编辑连接…', icon: 'edit', action: () => editConnection(id) },
        del: { label: '删除连接…', icon: 'trash', danger: true, action: () => deleteConnection(id) },
      };
      items = [built.connect, built.disconnect, built.refresh, '-', built.edit, built.del];
    } else if (node === 'folder') {
      const f = row.dataset.folder;
      if (f === 'brokers') items = [{ label: '刷新 Brokers', icon: 'refresh', action: () => { ensureBrokers(id, true).then(() => renderTree()); } }];
      if (f === 'topics') items = [
        { label: '创建 Topic…', icon: 'plus', action: () => KM.openCreateTopicDialog(id) },
        { label: '刷新 Topics', icon: 'refresh', action: () => refreshConnTree(id) },
      ];
      if (f === 'groups') items = [{ label: '刷新消费组', icon: 'refresh', action: () => { ensureGroups(id, true).then(() => { renderTree(); const t = state.tabs.find((x) => x.key === tabKey({ connId: id, kind: 'groups-list', subject: '' })); if (t) Views['groups-list'].refresh(t); }); } }];
    } else if (node === 'topic') {
      items = [
        { label: '打开 Data 页', icon: 'topic', action: () => openTab({ connId: id, kind: 'topic-data', subject: topic }) },
        { label: '发送消息…', icon: 'send', action: () => KM.openSendDialog({ connId: id, topic, partition: null }) },
        { label: '创建 Topic…', icon: 'plus', action: () => KM.openCreateTopicDialog(id) },
        { label: '刷新', icon: 'refresh', action: () => refreshConnTree(id) },
      ];
    } else if (node === 'partitions-folder') {
      items = [{ label: '刷新分区', icon: 'refresh', action: () => ensurePartitions(id, topic, true).then(() => renderTree()) }];
    } else if (node === 'partition') {
      items = [
        { label: '打开分区 Data 页', icon: 'topic', action: () => openTab({ connId: id, kind: 'partition-data', subject: topic, partition: Number(partition) }) },
        { label: '发送消息到该分区…', icon: 'send', action: () => KM.openSendDialog({ connId: id, topic, partition: Number(partition) }) },
      ];
    } else if (node === 'group') {
      items = [{ label: '刷新消费组', icon: 'refresh', action: () => { openTab({ connId: id, kind: 'group-detail', subject: group }); } }];
    } else if (node === 'broker') {
      items = [{ label: '打开 Brokers 列表', icon: 'list', action: () => openTab({ connId: id, kind: 'brokers-list', subject: '', params: { highlight: Number(row.dataset.broker) } }) }];
    }
    items = items.filter((x) => x !== null && x !== undefined);
    if (!items.length) return;
    openContextMenu(e, items);
  }

  async function refreshConnTree(connId) {
    try {
      await Promise.all([ensureBrokers(connId, true), ensureTopics(connId, true), ensureGroups(connId, true)]);
      state.treeLoaded.add('brokers:' + connId);
      state.treeLoaded.add('topics:' + connId);
      state.treeLoaded.add('groups:' + connId);
      renderTree();
      renderStatusbar();
      toast('已刷新「' + connName(connId) + '」的 Brokers / Topics / Consumer Groups');
    } catch (e) { toast('刷新失败：' + e.message, 'error'); }
  }

  // ---------------------------------------------------------------------------
  // 全局刷新（工具栏 / F5）
  // ---------------------------------------------------------------------------
  function refreshCurrent() {
    const tab = activeTab();
    if (!tab) { renderTree(); return; }
    refreshTab(tab);
  }

  // ---------------------------------------------------------------------------
  // 路由（供评审深链 & 截图使用：index.html#/topic/c1/orders.events/data?auto=1）
  // ---------------------------------------------------------------------------
  async function ensureConnectedForRoute(connId) {
    if (!connById(connId)) { toast('深链中的连接不存在：' + connId, 'error'); return; }
    if (!isConnected(connId)) await connect(connId, { silent: true });
    if (isConnected(connId)) {
      await Promise.allSettled([ensureBrokers(connId), ensureTopics(connId), ensureGroups(connId)]);
    }
  }

  async function handleRoute() {
    let raw = '';
    try { raw = decodeURI(location.hash || '').replace(/^#\/?/, ''); } catch (e) { raw = ''; }
    if (!raw) return;
    const qIdx = raw.indexOf('?');
    const path = qIdx >= 0 ? raw.slice(0, qIdx) : raw;
    const qs = qIdx >= 0 ? raw.slice(qIdx + 1) : '';
    const q = {};
    new URLSearchParams(qs).forEach((v, k) => { q[k] = v; });
    const parts = path.split('/').filter(Boolean).map((p) => { try { return decodeURIComponent(p); } catch (e) { return p; } });
    const clearHash = () => { try { history.replaceState(null, '', location.pathname + location.search + '#/'); } catch (e) { /* ignore */ } };

    if (parts[0] === 'dialog') {
      clearHash();
      const kind = parts[1];
      if (kind === 'connection') { const connId = q.id || null; if (connId) await editConnection(connId); else KM.openConnectionDialog(); return; }
      const connId = q.conn || 'c1';
      if (kind === 'send') {
        await ensureConnectedForRoute(connId);
        KM.openSendDialog({ connId, topic: q.topic || 'orders.events', partition: q.partition != null ? Number(q.partition) : null, mode: q.mode === 'batch' ? 'batch' : 'single' });
        return;
      }
      if (kind === 'create-topic') { await ensureConnectedForRoute(connId); KM.openCreateTopicDialog(connId); return; }
      if (kind === 'settings') { KM.openSettingsDialog(); return; }
      if (kind === 'guide') { KM.openDemoGuide(); return; }
      return;
    }
    if (parts[0] === 'welcome' || parts[0] === 'home') { openHome(); return; }
    const connId = parts[1];
    if (!connId) return;
    await ensureConnectedForRoute(connId);
    if (parts[0] === 'topic') {
      const topic = parts[2];
      const view = parts[3] || 'data';
      if (view === 'properties') openTab({ connId, kind: 'topic-properties', subject: topic, params: { inner: 'properties' } });
      else if (view === 'partitions') openTab({ connId, kind: 'topic-properties', subject: topic, params: { inner: 'partitions' } });
      else openTab({ connId, kind: 'topic-data', subject: topic, params: q });
    } else if (parts[0] === 'partition') {
      openTab({ connId, kind: 'partition-data', subject: parts[2], partition: Number(parts[3]), params: q });
    } else if (parts[0] === 'topics') openTab({ connId, kind: 'topics-list', subject: '' });
    else if (parts[0] === 'brokers') openTab({ connId, kind: 'brokers-list', subject: '', params: q });
    else if (parts[0] === 'groups') openTab({ connId, kind: 'groups-list', subject: '' });
    else if (parts[0] === 'group') openTab({ connId, kind: 'group-detail', subject: parts[2] });
  }

  function markTopicStale(connId, topic) {
    state.tabs.forEach((t) => {
      if (t.connId === connId && t.subject === topic && (t.kind === 'topic-data' || t.kind === 'partition-data')) {
        t.state.staleNotice = true;
      }
    });
    const tab = activeTab();
    if (tab && tab.connId === connId && tab.subject === topic && (tab.kind === 'topic-data' || tab.kind === 'partition-data')) {
      const def = Views[tab.kind];
      if (def && def.repaint) def.repaint(tab);
    }
  }

  // ---------------------------------------------------------------------------
  // 启动
  // ---------------------------------------------------------------------------
  async function boot() {
    state.settings = await A.settings_get();
    state.info = await A.app_info();
    state.connections = await A.connections_list();
    for (const c of state.connections) {
      try { state.connDetails[c.id] = await A.connection_get(c.id); } catch (e) { /* ignore */ }
      state.connStatus[c.id] = { status: 'disconnected' };
    }
    // 离线演示集群：预置连接失败状态，便于直接查看 P-09 失败节点态（EX-03）
    if (state.connStatus.c3) {
      state.connStatus.c3 = {
        status: 'failed',
        error: { code: 'connection_timeout', message: '连接超时（10s），请检查网络、防火墙或地址端口', hint: '确认地址端口可达；可点击「编辑连接」修正后重试（EX-03）', raw: 'Local: Timed out', retryable: true },
      };
    }
    const home = makeTab(HOME_SPEC);
    state.tabs.push(home);
    state.activeTabId = home.id;

    renderToolbar();
    renderTree();
    renderTabs();
    renderWorkspace();
    renderStatusbar();
    bindShell();

    // 原型演示便利：默认连接「本地开发集群」，方便直接评审数据页（真实应用遵循 BR-C10 不自动重连）
    if (connById('c1')) {
      await connect('c1', { silent: true });
      await Promise.allSettled([ensureBrokers('c1'), ensureTopics('c1'), ensureGroups('c1')]);
      state.expanded.add('conn:c1');
      renderTree();
      renderTabs();
      renderWorkspace();
      renderStatusbar();
    }
  }

  let shellBound = false;
  function bindShell() {
    if (shellBound) return;
    shellBound = true;
    document.getElementById('toolbar').addEventListener('click', (e) => {
      const b = e.target.closest('[data-tb]');
      if (!b) return;
      const act = b.dataset.tb;
      if (act === 'new-conn') KM.openConnectionDialog();
      else if (act === 'refresh') refreshCurrent();
      else if (act === 'guide') KM.openDemoGuide();
      else if (act === 'settings') KM.openSettingsDialog();
    });
    document.getElementById('tabbar').addEventListener('click', (e) => {
      const x = e.target.closest('[data-tab-close]');
      if (x) { e.stopPropagation(); closeTab(x.dataset.tabClose); return; }
      const t = e.target.closest('[data-tab]');
      if (t) activateTab(t.dataset.tab);
    });
    document.getElementById('tree').addEventListener('click', onTreeClick);
    document.getElementById('tree').addEventListener('dblclick', onTreeDblClick);
    document.getElementById('tree').addEventListener('contextmenu', onTreeContextMenu);
    document.getElementById('statusbar').addEventListener('click', (e) => {
      const b = e.target.closest('[data-sb-cancel]');
      if (!b) return;
      const t = state.bgTasks.get(b.dataset.sbCancel);
      if (t) t.cancel();
    });
    // 侧栏宽度拖拽
    const resizer = document.getElementById('sidebar-resizer');
    resizer.addEventListener('mousedown', (e) => {
      e.preventDefault();
      const startX = e.clientX;
      const startW = state.sidebarWidth;
      const move = (ev) => {
        state.sidebarWidth = Math.max(210, Math.min(460, startW + ev.clientX - startX));
        document.documentElement.style.setProperty('--sidebar-w', state.sidebarWidth + 'px');
      };
      const up = () => { window.removeEventListener('mousemove', move); window.removeEventListener('mouseup', up); };
      window.addEventListener('mousemove', move);
      window.addEventListener('mouseup', up);
    });
    window.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') {
        if (ctxCleanup) { closeContextMenu(); return; }
        if (modalStack.length) { const top = modalStack[modalStack.length - 1]; if (top.opts.backdropClose !== false) top.close('esc'); }
      }
      if (e.key === 'F5') { e.preventDefault(); refreshCurrent(); }
    });
  }

  function renderAll() {
    renderToolbar();
    renderTree();
    renderTabs();
    renderWorkspace();
    renderStatusbar();
  }

  window.KM = {
    state, Views, boot, handleRoute, renderAll,
    // helpers
    esc, icon, fmtTs, fmtInt, fmtBytes, hexOfText, uuid, sleep, toast,
    openModal, confirmDialog, openContextMenu, closeContextMenu,
    // tabs
    openTab, closeTab, activateTab, activeTab, openHome, renderTabs, renderWorkspace, refreshTab, refreshCurrent,
    renderTree, renderStatusbar, renderToolbar,
    // connections
    connById, connName, connStatus, isConnected, insecureTls, connect, disconnect, editConnection, deleteConnection,
    // caches
    clusterCache, ensureBrokers, ensureTopics, ensureGroups, ensurePartitions, ensureProps, ensurePrefs, setPrefs,
    // misc
    registerTask, unregisterTask, markTopicStale, refreshConnTree, toggleExpand, lazyLoad,
    // dialog openers are attached by ui-dialogs.js
  };
})();
