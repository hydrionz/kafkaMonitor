/*
 * Kafka Monitor 交互原型 · P-06 消费组列表与详情
 *  - groups-list：骨架屏加载 / 搜索 / 状态徽标 / 总 Lag / 无提交分区 / 双击进入详情
 *  - group-detail：分区位点表（ok / 无提交 / 已过期 / 异常）+ 成员与分配 + 重平衡提示（EX-20）
 */
(function () {
  'use strict';

  const KM = window.KM;
  const A = window.KmMockApi;
  const icon = KM.icon;
  const esc = KM.esc;

  function isActive(tab) { const t = KM.activeTab(); return !!t && t.id === tab.id; }
  function stateBadge(st) {
    const s = String(st || '').toLowerCase();
    let cls = 'gray';
    if (s === 'stable') cls = 'green';
    else if (s === 'empty' || s === 'dead') cls = 'gray';
    else if (s === 'preparingrebalance' || s === 'completingrebalance' || s === 'assigning' || s === 'reconciling') cls = 'amber';
    else if (s === 'stable') cls = 'green';
    return '<span class="badge state ' + cls + '">' + esc(st || '-') + '</span>';
  }
  function lagText(v) {
    if (v == null) return '-';
    return KM.fmtInt(v);
  }

  // ===========================================================================
  // 消费组列表
  // ===========================================================================
  function filteredGroups(tab) {
    const rows = tab.state.rows || [];
    const q = (tab.state.search || '').trim().toLowerCase();
    return rows.filter((g) => !q || String(g.groupId || '').toLowerCase().includes(q));
  }
  function groupsTableHtml(tab) {
    const st = tab.state;
    if (st.loading) {
      let rows = '';
      for (let i = 0; i < 6; i++) {
        rows += '<tr class="skel-row"><td><span class="skel w60"></span></td><td><span class="skel w60"></span></td><td><span class="skel w40"></span></td><td><span class="skel w40"></span></td><td><span class="skel w60"></span></td><td><span class="skel w40"></span></td><td><span class="skel w60"></span></td></tr>';
      }
      return '<table class="table"><thead><tr><th>Group ID</th><th style="width:170px">状态</th><th style="width:110px">协议</th><th style="width:80px">成员数</th><th style="width:110px">总 Lag</th><th style="width:130px">无提交分区</th><th style="width:110px">操作</th></tr></thead><tbody>' + rows + '</tbody></table>';
    }
    if (st.loadError) {
      const e = st.loadError;
      return '<div class="banner error"><div class="banner-main">' + icon('warning') + ' <b>加载消费组失败：' + esc(e.message || '未知错误') + '</b>' + (e.hint ? '<div class="banner-sub">建议：' + esc(e.hint) + '</div>' : '') + '</div><div class="banner-actions"><button type="button" class="btn sm" data-act="refresh">' + icon('refresh') + ' 重试</button></div></div>';
    }
    const all = st.rows || [];
    const rows = filteredGroups(tab);
    if (!all.length) {
      return '<div class="empty-state"><div class="empty-ico">' + icon('users') + '</div><div class="empty-title">该集群暂无消费组</div><div class="empty-desc">当前集群没有已注册的 Consumer Group（DescribeGroups 返回为空）。</div></div>';
    }
    if (!rows.length) {
      return '<div class="empty-state"><div class="empty-ico">' + icon('search') + '</div><div class="empty-title">没有匹配的消费组</div><div class="empty-desc">没有 group id 包含「' + esc(st.search) + '」的消费组。</div></div>';
    }
    return '<table class="table clickable-rows"><thead><tr><th>Group ID</th><th style="width:170px">状态</th><th style="width:110px">协议</th><th style="width:80px">成员数</th><th style="width:110px">总 Lag</th><th style="width:130px">无提交分区</th><th style="width:110px">操作</th></tr></thead><tbody>' +
      rows.map((g) =>
        '<tr data-group="' + esc(g.groupId) + '"' + (st.selected === g.groupId ? ' class="selected"' : '') + '>' +
          '<td><a href="javascript:void(0)" class="link mono" data-open="' + esc(g.groupId) + '">' + esc(g.groupId || '-') + '</a></td>' +
          '<td>' + stateBadge(g.state) + '</td>' +
          '<td class="mono">' + esc(g.protocolType || '-') + '</td>' +
          '<td class="mono">' + g.memberCount + '</td>' +
          '<td class="mono">' + lagText(g.totalLag) + '</td>' +
          '<td>' + (g.partitionsWithoutCommit > 0 ? '<span class="warn-text">' + icon('warning') + ' ' + g.partitionsWithoutCommit + '</span>' : '<span class="muted">0</span>') + '</td>' +
          '<td><button type="button" class="link-btn" data-open="' + esc(g.groupId) + '">查看详情</button></td>' +
        '</tr>'
      ).join('') + '</tbody></table>';
  }
  function paintGroupsTable(tab) {
    const wrap = document.getElementById('gl-table-wrap');
    if (wrap) wrap.innerHTML = groupsTableHtml(tab);
    const cnt = document.getElementById('gl-count');
    if (cnt) {
      const all = (tab.state.rows || []).length;
      cnt.textContent = all ? '显示 ' + filteredGroups(tab).length + ' / ' + all + ' 个' : '';
    }
  }

  KM.Views['groups-list'] = {
    init() { return { search: '', loading: true, rows: null, loadError: null, selected: null, _sTimer: null }; },
    async onOpen(tab) { await KM.Views['groups-list'].load(tab, false); },
    async load(tab, force) {
      const st = tab.state;
      st.loading = true; st.loadError = null;
      if (isActive(tab)) KM.renderWorkspace();
      try { st.rows = await KM.ensureGroups(tab.connId, !!force); } catch (e) { st.loadError = e; }
      st.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
    },
    refresh(tab) { KM.Views['groups-list'].load(tab, true); },
    render(tab) {
      const st = tab.state;
      const c = KM.connById(tab.connId);
      return (
        '<div class="view page">' +
          '<div class="view-head">' +
            '<div class="view-title-wrap"><h1 class="view-title">' + icon('users') + ' Consumer Groups</h1>' +
            '<div class="view-sub">连接 ' + esc(c ? c.name : tab.connId) + ' · 手动刷新（BR-B03）· 总 Lag = 可计算分区 lag 之和（BR-G05）</div></div>' +
            '<div class="view-actions"><button type="button" class="btn" data-act="refresh">' + icon('refresh', st.loading ? 'spin' : '') + ' 刷新</button></div>' +
          '</div>' +
          '<div class="card">' +
            '<div class="list-toolbar">' +
              '<span class="search-box">' + icon('search') + '<input class="input" id="gl-search" type="text" placeholder="搜索 group id…" value="' + esc(st.search) + '" /></span>' +
              '<span class="muted">双击行或点击「查看详情」进入消费组详情</span>' +
              '<span class="dv-spacer"></span>' +
              '<span class="dv-count" id="gl-count"></span>' +
            '</div>' +
            '<div id="gl-table-wrap" class="table-wrap">' + groupsTableHtml(tab) + '</div>' +
          '</div>' +
        '</div>'
      );
    },
    bind(tab, ws) {
      const st = tab.state;
      const root = ws.firstElementChild;
      root.addEventListener('click', (e) => {
        const act = e.target.closest('[data-act="refresh"]');
        if (act) { KM.Views['groups-list'].refresh(tab); return; }
        const open = e.target.closest('[data-open]');
        if (open) { KM.openTab({ connId: tab.connId, kind: 'group-detail', subject: open.dataset.open }); return; }
        const row = e.target.closest('tr[data-group]');
        if (row) { st.selected = row.dataset.group; paintGroupsTable(tab); }
      });
      root.addEventListener('dblclick', (e) => {
        const row = e.target.closest('tr[data-group]');
        if (row) KM.openTab({ connId: tab.connId, kind: 'group-detail', subject: row.dataset.group });
      });
      const search = root.querySelector('#gl-search');
      search.addEventListener('input', () => {
        st.search = search.value;
        if (st._sTimer) clearTimeout(st._sTimer);
        st._sTimer = setTimeout(() => paintGroupsTable(tab), 100);
      });
    },
  };

  // ===========================================================================
  // 消费组详情
  // ===========================================================================
  const OFFSET_STATUS = {
    ok: { label: 'ok', cls: 'green' },
    no_commit: { label: '无提交', cls: 'gray' },
    expired: { label: '已过期', cls: 'amber' },
    anomaly: { label: '异常', cls: 'red' },
  };

  function offsetsTableHtml(detail) {
    if (!detail.offsets.length) {
      return '<div class="empty-state"><div class="empty-ico">' + icon('search') + '</div><div class="empty-title">该消费组暂无已提交的 offset</div><div class="empty-desc">可能是新建消费组尚未开始消费（无成员、无提交位点）。</div></div>';
    }
    return '<div class="table-wrap"><table class="table clickable-rows"><thead><tr>' +
      '<th>Topic</th><th style="width:90px">Partition</th><th style="width:130px">Committed</th><th style="width:120px">Log Start</th><th style="width:120px">Log End</th><th style="width:100px">Lag</th><th style="width:170px">状态</th>' +
      '</tr></thead><tbody>' +
      detail.offsets.map((o) => {
        const meta = OFFSET_STATUS[o.status] || OFFSET_STATUS.no_commit;
        const rowCls = o.status === 'expired' ? ' row-expired' : o.status === 'anomaly' ? ' row-anomaly' : o.status === 'no_commit' ? ' row-nocommit' : '';
        return '<tr class="' + rowCls + '" data-topic="' + esc(o.topic) + '" data-partition="' + o.partition + '">' +
          '<td class="mono">' + esc(o.topic) + '</td>' +
          '<td class="mono">' + o.partition + '</td>' +
          '<td class="mono">' + (o.committedOffset == null ? '-' : KM.fmtInt(o.committedOffset)) + '</td>' +
          '<td class="mono">' + KM.fmtInt(o.logStart) + '</td>' +
          '<td class="mono">' + KM.fmtInt(o.logEnd) + '</td>' +
          '<td class="mono">' + (o.lag == null ? '-' : KM.fmtInt(o.lag)) + '</td>' +
          '<td class="status-cell">' + '<span class="badge ' + meta.cls + '">' + meta.label + '</span>' +
            (o.status === 'expired' ? '<span class="muted small">committed &lt; start</span>' : '') +
            (o.status === 'anomaly' ? '<span class="muted small">committed &gt; end</span>' : '') +
          '</td></tr>';
      }).join('') +
      '</tbody></table></div>';
  }

  function membersTableHtml(detail) {
    if (!detail.members.length) {
      return '<div class="empty-state"><div class="empty-ico">' + icon('users') + '</div><div class="empty-title">该消费组当前没有活跃成员</div><div class="empty-desc">消费组状态为 ' + esc(detail.summary.state) + '；空组（无活跃成员但有提交）仍会展示分区位点（BR-G04）。</div></div>';
    }
    return '<div class="table-wrap"><table class="table"><thead><tr><th>Member ID</th><th style="width:200px">Client ID</th><th style="width:140px">Host</th><th>分配分区</th></tr></thead><tbody>' +
      detail.members.map((m) =>
        '<tr><td class="mono small" title="' + esc(m.memberId) + '">' + esc(m.memberId) + '</td>' +
        '<td class="mono">' + esc(m.clientId) + '</td>' +
        '<td class="mono">' + esc(m.host) + '</td>' +
        '<td>' + (m.assignments.length ? m.assignments.map((a) => '<span class="assign-chip mono">' + esc(a.topic) + ': ' + a.partitions.join(', ') + '</span>').join(' ') : '<span class="muted">-</span>') + '</td></tr>'
      ).join('') + '</tbody></table></div>';
  }

  function detailBodyHtml(tab) {
    const st = tab.state;
    if (st.error && !st.detail) {
      const e = st.error;
      return '<div class="banner error"><div class="banner-main">' + icon('warning') + ' <b>加载消费组详情失败：' + esc(e.message || '未知错误') + '</b>' + (e.hint ? '<div class="banner-sub">建议：' + esc(e.hint) + '</div>' : '') + '</div><div class="banner-actions"><button type="button" class="btn sm" data-act="refresh">' + icon('refresh') + ' 重试</button></div></div>';
    }
    if (!st.detail) {
      return '<div class="card"><div class="loading-block">' + icon('refresh', 'spin') + ' 正在读取消费组位点与成员（group_detail）…</div></div>';
    }
    const d = st.detail;
    const expired = d.offsets.filter((o) => o.status === 'expired').length;
    const anomaly = d.offsets.filter((o) => o.status === 'anomaly').length;
    const noCommit = d.offsets.filter((o) => o.status === 'no_commit').length;
    let banners = '';
    (d.notices || []).forEach((n) => {
      banners += '<div class="banner warn">' + icon('warning') + ' ' + esc(n.message) + '</div>';
    });
    if (expired || anomaly || noCommit) {
      const parts = [];
      if (expired) parts.push(expired + ' 个分区 committed offset 已过期（小于 log start）');
      if (anomaly) parts.push(anomaly + ' 个分区 committed offset 异常（大于 log end）');
      if (noCommit) parts.push(noCommit + ' 个分区无提交（committed 显示 -）');
      banners += '<div class="banner warn sm">' + icon('info') + ' ' + esc(parts.join('；')) + ' — 以上分区不计入总 Lag（BR-G02 / BR-G03）。</div>';
    }
    const body = st.inner === 'members' ? membersTableHtml(d) : offsetsTableHtml(d);
    return banners +
      '<div class="subtabs" role="tablist">' +
        '<button type="button" class="subtab' + (st.inner !== 'members' ? ' active' : '') + '" data-inner="offsets" role="tab">分区位点' + (d.offsets.length ? ' (' + d.offsets.length + ')' : '') + '</button>' +
        '<button type="button" class="subtab' + (st.inner === 'members' ? ' active' : '') + '" data-inner="members" role="tab">成员 (' + d.members.length + ')</button>' +
      '</div>' +
      '<div class="card">' + body + '</div>';
  }

  KM.Views['group-detail'] = {
    init(tab, params) { return { inner: params && params.inner === 'members' ? 'members' : 'offsets', detail: null, loading: true, error: null }; },
    onParams(tab, params) { if (params && (params.inner === 'members' || params.inner === 'offsets')) tab.state.inner = params.inner; },
    async onOpen(tab) { await KM.Views['group-detail'].load(tab); },
    async load(tab) {
      const st = tab.state;
      st.loading = true; st.error = null;
      if (isActive(tab)) KM.renderWorkspace();
      try { st.detail = await A.group_detail(tab.connId, tab.subject); } catch (e) { st.error = e; }
      st.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
    },
    refresh(tab) { KM.Views['group-detail'].load(tab); },
    render(tab) {
      const st = tab.state;
      const d = st.detail;
      const titleBadges = d
        ? stateBadge(d.summary.state) +
          '<span class="badge gray">协议 ' + esc(d.summary.protocolType || '-') + '</span>' +
          '<span class="badge gray">' + d.summary.memberCount + ' 成员</span>' +
          (d.summary.totalLag != null ? '<span class="badge blue">总 Lag ' + KM.fmtInt(d.summary.totalLag) + '</span>' : '') +
          (d.summary.partitionsWithoutCommit > 0 ? '<span class="badge amber">' + icon('warning') + ' ' + d.summary.partitionsWithoutCommit + ' 个分区无提交</span>' : '')
        : '';
      const sub = d
        ? 'Consumer Group · 连接 ' + esc(KM.connName(tab.connId)) + ' · Lag = log end offset − committed offset（BR-G01）'
        : 'Consumer Group · 连接 ' + esc(KM.connName(tab.connId));
      return (
        '<div class="view page" id="gd-root">' +
          '<div class="view-head">' +
            '<div class="view-title-wrap"><h1 class="view-title">' + icon('users') + ' <span class="mono">' + esc(tab.subject) + '</span> ' + titleBadges + '</h1>' +
            '<div class="view-sub">' + sub + '</div></div>' +
            '<div class="view-actions"><button type="button" class="btn" data-act="refresh"' + (st.loading ? ' disabled' : '') + '>' + icon('refresh', st.loading ? 'spin' : '') + ' 刷新</button></div>' +
          '</div>' +
          (st.loading ? '<div class="loading-bar"><span></span></div>' : '') +
          '<div id="gd-body">' + detailBodyHtml(tab) + '</div>' +
        '</div>'
      );
    },
    bind(tab, ws) {
      const st = tab.state;
      const root = ws.firstElementChild;
      root.addEventListener('click', (e) => {
        const act = e.target.closest('[data-act="refresh"]');
        if (act) { KM.Views['group-detail'].refresh(tab); return; }
        const inner = e.target.closest('[data-inner]');
        if (inner) { st.inner = inner.dataset.inner; KM.renderWorkspace(); }
      });
    },
  };
})();
