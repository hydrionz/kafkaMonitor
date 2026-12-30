/*
 * Kafka Monitor 交互原型 · 浏览类页面：
 *  - home：评审导航（深链直达各 P0 页面 / 状态）+ 原型覆盖说明
 *  - topics-list：P-03 Topics 列表（搜索 / 显示内部 Topic / 创建 Topic / 刷新）
 *  - brokers-list：P-03 Brokers 列表
 *  - topic-properties：P-03 Topic Properties（属性 / 分区 两个页签 + 内容类型本地设置）
 */
(function () {
  'use strict';

  const KM = window.KM;
  const A = window.KmMockApi;
  const icon = KM.icon;
  const esc = KM.esc;

  function isActive(tab) { const t = KM.activeTab(); return !!t && t.id === tab.id; }
  function skeletonRows(cols) {
    let h = '';
    for (let i = 0; i < 6; i++) {
      h += '<tr class="skel-row">';
      for (let c = 0; c < cols; c++) h += '<td><span class="skel' + (c === 0 ? ' w60' : c === 1 ? ' w40' : ' w80') + '"></span></td>';
      h += '</tr>';
    }
    return h;
  }
  function emptyState(ico, title, desc) {
    return '<div class="empty-state"><div class="empty-ico">' + icon(ico) + '</div><div class="empty-title">' + esc(title) + '</div><div class="empty-desc">' + desc + '</div></div>';
  }

  // ===========================================================================
  // Home（评审导航）
  // ===========================================================================
  const NAV_GROUPS = [
    {
      title: 'P0 页面直达',
      items: [
        { ico: 'plus', title: 'P-02 连接管理对话框（新建 / 编辑）', desc: '安全协议切换、Test 成功/失败态、字段级校验、TLS 不安全警示', href: '#/dialog/connection' },
        { ico: 'topic', title: 'P-04 消息数据页 · 主题级（已拉取 24 条）', desc: '读取条 · 过滤栏 · 消息列表 · 详情面板（orders.events）', href: '#/topic/c1/orders.events/data?auto=1' },
        { ico: 'file', title: 'P-04 详情：JSON 美化（Value → JSON）', desc: '选中 offset 1001，查看 Key / Value 查看器与格式切换', href: '#/topic/c1/orders.events/data?auto=1&select=0:1001&vfmt=json' },
        { ico: 'file', title: 'P-04 详情：XML 美化 + Header 检查', desc: '选中 offset 1002（content-type: application/xml），Value 以 XML 美化', href: '#/topic/c1/orders.events/data?auto=1&select=0:1002&vfmt=xml' },
        { ico: 'file', title: 'P-04 详情：二进制消息（自动 Hex）', desc: '选中 offset 1005（非法 UTF-8 → Hex 回退提示）', href: '#/partition/c1/orders.events/0/data?auto=1&select=0:1005' },
        { ico: 'file', title: 'P-04 详情：墓碑消息 null value', desc: '选中 offset 1007（value 为 null）', href: '#/topic/c1/orders.events/data?auto=1&select=0:1007' },
        { ico: 'file', title: 'P-04 详情：大消息截断（模拟 1.32 MiB）', desc: '选中 offset 1009：截断提示 + 保存原始字节（BR-M09 / EX-11）', href: '#/topic/c1/orders.events/data?auto=1&select=0:1009' },
        { ico: 'list', title: 'P-03 Topics 列表页', desc: '搜索、显示内部 Topic、创建 Topic、刷新', href: '#/topics/c1' },
        { ico: 'server', title: 'P-03 Brokers 列表页', desc: 'Broker ID / Host / Port / Rack（不可得显示 "-"）', href: '#/brokers/c1' },
        { ico: 'topic', title: 'P-03 Topic 属性（Properties 页签）', desc: '基本信息、内容类型本地设置、只读配置项', href: '#/topic/c1/orders.events/properties' },
        { ico: 'partition', title: 'P-03 分区列表（Partitions 页签）', desc: 'Leader / Replicas / ISR / Start / End / 约消息数 / 大小', href: '#/topic/c1/orders.events/partitions' },
        { ico: 'send', title: 'P-05 发送消息对话框（Topic 级）', desc: '单条 / 批量、Headers、目标分区、发送结果与重试', href: '#/dialog/send?topic=orders.events' },
        { ico: 'send', title: 'P-05 发送消息对话框 · 批量模式', desc: '多行文本、分隔符、Key/Value 格式、行号级校验与重试失败项', href: '#/dialog/send?topic=orders.events&mode=batch' },
        { ico: 'users', title: 'P-06 消费组列表页', desc: 'Group ID / 状态 / 协议 / 成员数 / 总 Lag / 无提交分区（骨架屏加载）', href: '#/groups/c1' },
        { ico: 'users', title: 'P-06 消费组详情（过期 / 异常 / 无提交）', desc: 'g-order-consumer：分区位点表 + 成员 + 异常标注', href: '#/group/c1/g-order-consumer' },
        { ico: 'plus', title: 'P-07 创建 Topic 对话框', desc: '命名规则校验、分区数 / 副本数、配置项、服务端错误翻译', href: '#/dialog/create-topic' },
        { ico: 'gear', title: 'P-08 全局设置对话框', desc: '读取 / 显示 / 连接 / 日志 / 关于，保存即时生效', href: '#/dialog/settings' },
      ],
    },
    {
      title: 'P-09 空 / 加载 / 错误 / 取消 / 边界态直达',
      items: [
        { ico: 'search', title: 'From Offset 越界（≥ end → 空结果 + 范围提示）', desc: '分区 0 范围 [1000, 1010)，请求 offset 2000（EX-09）', href: '#/partition/c1/orders.events/0/data?auto=1&pos=from_offset&offset=2000' },
        { ico: 'search', title: 'From Offset 小于 start（自动修正 + 提示）', desc: '请求 offset 999 → 自动从 1000 开始（BR-M02 / EX-09）', href: '#/partition/c1/orders.events/0/data?auto=1&pos=from_offset&offset=999' },
        { ico: 'search', title: 'From Timestamp 无消息（EX-10）', desc: '选择 2027-01-01 之后没有消息', href: '#/topic/c1/orders.events/data?auto=1&pos=from_timestamp&ts=2027-01-01T00:00' },
        { ico: 'search', title: 'To Timestamp 无消息（EX-10）', desc: '选择 13:00 之前没有消息（数据均在 14:00 后）', href: '#/topic/c1/orders.events/data?auto=1&pos=to_timestamp&ts=2026-12-30T13:00' },
        { ico: 'info', title: '连接失败节点（离线演示集群）', desc: '左侧树 c3 节点为失败态 ✕（预置），含错误摘要 + 重试 / 编辑连接', href: '#/groups/c1' },
        { ico: 'users', title: '消费组重平衡中（EX-20）', desc: 'g-rebalance-demo：PreparingRebalance 顶部提示稍后刷新', href: '#/group/c1/g-rebalance-demo' },
        { ico: 'users', title: '空消费组 / 无提交位点', desc: 'g-new-empty：无已提交 offset 的空状态', href: '#/group/c1/g-new-empty' },
        { ico: 'help', title: '演示触发词与操作指南', desc: '如何在连接 Test / 发送 / 创建 Topic / 拉取中触发各类错误态', href: '#/dialog/guide' },
      ],
    },
  ];

  function renderHome(tab) {
    const st = KM.state;
    const groupsHtml = NAV_GROUPS.map((g) =>
      '<h2 class="home-h">' + esc(g.title) + '</h2>' +
      '<div class="nav-grid">' + g.items.map((it) =>
        '<a class="nav-card" href="' + esc(it.href) + '">' +
          '<span class="nav-ico">' + icon(it.ico) + '</span>' +
          '<span class="nav-body"><b>' + esc(it.title) + '</b><small>' + esc(it.desc) + '</small></span>' +
          '<span class="nav-arrow">' + icon('chevron') + '</span>' +
        '</a>'
      ).join('') + '</div>'
    ).join('');

    const coverage = [
      ['P-01 主窗口外壳', '工具栏 / Clusters 树（懒加载 + 右键菜单）/ 标签页 / 状态栏（后台任务可取消）'],
      ['P-02 连接管理对话框', 'Test 状态机 idle → testing → ok / failed；协议切换显隐 SASL / TLS；字段级校验；不安全 TLS 警示'],
      ['P-03 浏览页', 'Brokers 列表、Topics 列表（搜索 / 显示内部 Topic）、Topic Properties（配置项只读 + 内容类型本地保存 + 分区表）'],
      ['P-04 消息数据页', '五种读取位置、条数校验、加载 / 取消 / 错误 / 空态、过滤（子串 / 正则 / 非法正则）、列表预览（2 KiB 截断 / null）、详情查看器（Text / Hex / JSON / XML / 保存原始字节 / 大消息截断）'],
      ['P-05 发送消息对话框', '单条（Key/Value Null 开关、String/Hex、Headers）/ 批量（模式、分隔符、格式、行号级校验、进度、部分失败与重试失败项）'],
      ['P-06 消费组列表与详情', '列表（骨架屏 / 搜索 / 状态徽标 / 总 Lag / 无提交分区）、详情（分区位点表 + ok / 无提交 / 已过期 / 异常 + 成员与分配）'],
      ['P-07 创建 Topic 对话框', '命名规则就地校验 + `.`/`_` 警告、分区数 / 副本数范围、配置项重复提示、服务端错误翻译并保留表单'],
      ['P-08 全局设置对话框', '读取 / 显示 / 连接 / 日志 / 关于；保存即写入 settings.json 并即时生效'],
      ['P-09 通用状态与错误', '骨架屏、按钮 spinner、页内错误条（发生了什么 + 怎么办 + 重试）、Toast、连接失败节点、行号级错误'],
    ];

    return (
      '<div class="home">' +
        '<div class="home-hero">' +
          '<div class="home-logo" aria-hidden="true">K</div>' +
          '<div>' +
            '<h1>Kafka Monitor · 交互原型</h1>' +
            '<p>Kafka 开发调试客户端 · 框架无关先行版（静态 HTML + CSS + 原生 JS，无后端依赖）</p>' +
            '<div class="home-badges">' +
              '<span class="badge blue">02 技术路线：Tauri 2 + React 19 + TS + Vite（本 HTML 原型可直接演进）</span>' +
              '<span class="badge gray">Mock 数据对齐 02 §7.4 DTO 形状</span>' +
              '<span class="badge gray">页面规格对齐 02 §5.3 P-01 ~ P-09</span>' +
            '</div>' +
          '</div>' +
        '</div>' +
        '<div class="banner info">' + icon('info') + ' 本原型不连接真实 Kafka：mock-api.js 以 02 §7.3 同名命令 + §7.4 DTO 形状返回本地模拟数据，后续可逐函数替换为 ipc/client.ts。消息内容一律按不可信文本（等宽纯文本）渲染，不做 HTML 预览。P1 / P2 页面不在本次范围。</div>' +
        '<div class="home-quick">' +
          '<button type="button" class="btn primary" data-home-act="new-conn">' + icon('plus') + ' 新建连接</button>' +
          '<button type="button" class="btn" data-home-act="guide">' + icon('help') + ' 演示指南（触发词）</button>' +
          '<button type="button" class="btn" data-home-act="settings">' + icon('gear') + ' 全局设置</button>' +
          '<span class="muted">左侧树已预置 3 个演示连接：本地开发集群（已连接）、预发集群（SASL_SSL，已断开）、离线演示集群（失败态）</span>' +
        '</div>' +
        groupsHtml +
        '<h2 class="home-h">原型覆盖清单（对应 02 §5.5 交付约定）</h2>' +
        '<div class="card"><table class="table cover-table"><thead><tr><th style="width:210px">页面 / 状态</th><th>原型已覆盖内容</th></tr></thead><tbody>' +
          coverage.map(([a, b]) => '<tr><td><b>' + esc(a) + '</b></td><td>' + esc(b) + '</td></tr>').join('') +
        '</tbody></table></div>' +
        '<div class="home-foot muted">原型版本 ' + esc(st.info ? st.info.version : '-') + ' · 视觉风格为前端设计，不复刻 Offset Explorer 界面与品牌元素（01 §1.3）· 视觉 Token 与组件结构待 02 确认技术路线后在 React 工程中落地</div>' +
      '</div>'
    );
  }

  function bindHome(tab, ws) {
    const root = ws.firstElementChild;
    root.addEventListener('click', (e) => {
      const b = e.target.closest('[data-home-act]');
      if (!b) return;
      const act = b.dataset.homeAct;
      if (act === 'new-conn') KM.openConnectionDialog();
      else if (act === 'guide') KM.openDemoGuide();
      else if (act === 'settings') KM.openSettingsDialog();
    });
  }

  KM.Views.home = { init: () => ({}), render: renderHome, bind: bindHome };

  // ===========================================================================
  // Topics 列表（P-03）
  // ===========================================================================
  function totalTopics(tab) {
    const c = KM.state.clusters[tab.connId];
    return c && c.topics ? c.topics : [];
  }
  function filteredTopics(tab) {
    const all = totalTopics(tab);
    const showInternal = KM.state.settings.showInternalTopics;
    const q = (tab.state.search || '').trim().toLowerCase();
    return all.filter((t) => (showInternal || !t.internal) && (!q || t.name.toLowerCase().includes(q)));
  }
  function topicsTableHtml(tab) {
    const st = tab.state;
    const c = KM.state.clusters[tab.connId] || {};
    const all = c.topics || [];
    const showInternal = KM.state.settings.showInternalTopics;
    if (st.loading || !c.topics) {
      return '<table class="table"><thead><tr><th>名称</th><th style="width:90px">分区数</th><th style="width:90px">副本数</th><th style="width:170px">操作</th></tr></thead><tbody>' + skeletonRows(4) + '</tbody></table>';
    }
    const visibleAll = all.filter((t) => showInternal || !t.internal);
    const rows = filteredTopics(tab);
    if (!visibleAll.length) {
      return emptyState('topic', '该集群还没有 Topic', '点击右上角「创建 Topic」新建第一个 Topic；内部 Topic 可通过「显示内部 Topic」开关查看。');
    }
    if (!rows.length) {
      return emptyState('search', '没有匹配的 Topic', '没有名称包含「' + esc(st.search) + '」的 Topic（当前显示 ' + esc(String(visibleAll.length)) + ' 个）。');
    }
    return '<table class="table clickable-rows">' +
      '<thead><tr><th>名称</th><th style="width:90px">分区数</th><th style="width:90px">副本数</th><th style="width:190px">操作</th></tr></thead>' +
      '<tbody>' + rows.map((t) =>
        '<tr data-name="' + esc(t.name) + '"' + (st.selectedName === t.name ? ' class="selected"' : '') + '>' +
          '<td><a href="javascript:void(0)" class="link mono" data-open="' + esc(t.name) + '">' + esc(t.name) + '</a>' + (t.internal ? ' <span class="mini-badge">内部</span>' : '') + '</td>' +
          '<td class="mono">' + t.partitionCount + '</td>' +
          '<td class="mono">' + t.replicationFactor + '</td>' +
          '<td><button type="button" class="link-btn" data-open="' + esc(t.name) + '">打开数据</button> <button type="button" class="link-btn" data-send="' + esc(t.name) + '">发送消息</button></td>' +
        '</tr>'
      ).join('') + '</tbody></table>';
  }
  function paintTopicsTable(tab) {
    const wrap = document.getElementById('tl-table-wrap');
    if (wrap) wrap.innerHTML = topicsTableHtml(tab);
    const cnt = document.getElementById('tl-count');
    if (cnt) {
      const all = totalTopics(tab);
      const showInternal = KM.state.settings.showInternalTopics;
      const visible = all.filter((t) => showInternal || !t.internal).length;
      cnt.textContent = '显示 ' + filteredTopics(tab).length + ' / ' + visible + ' 个（含内部共 ' + all.length + ' 个）';
    }
  }

  KM.Views['topics-list'] = {
    init() { return { search: '', loading: true, selectedName: null, _sTimer: null }; },
    async onOpen(tab) {
      try {
        await KM.ensureTopics(tab.connId);
      } catch (e) { KM.toast('加载 Topics 失败：' + (e && e.message ? e.message : e), 'error'); }
      tab.state.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
    },
    async refresh(tab) {
      tab.state.loading = true;
      if (isActive(tab)) KM.renderWorkspace();
      try { await KM.ensureTopics(tab.connId, true); } catch (e) { KM.toast('刷新失败：' + (e && e.message ? e.message : e), 'error'); }
      tab.state.loading = false;
      KM.renderTree();
      KM.renderStatusbar();
      if (isActive(tab)) KM.renderWorkspace();
    },
    render(tab) {
      const st = tab.state;
      const c = KM.connById(tab.connId);
      const showInternal = KM.state.settings.showInternalTopics;
      const all = totalTopics(tab);
      return (
        '<div class="view page">' +
          '<div class="view-head">' +
            '<div class="view-title-wrap"><h1 class="view-title">' + icon('topic') + ' Topics</h1>' +
            '<div class="view-sub">连接 ' + esc(c ? c.name : tab.connId) + (c ? '（' + esc(c.bootstrapServers) + '）' : '') + (c && c.securityProtocol !== 'PLAINTEXT' ? ' · ' + esc(c.securityProtocol) : '') + '</div></div>' +
            '<div class="view-actions">' +
              '<button type="button" class="btn primary" data-act="create">' + icon('plus') + ' 创建 Topic</button>' +
              '<button type="button" class="btn" data-act="refresh">' + icon('refresh') + ' 刷新</button>' +
            '</div>' +
          '</div>' +
          '<div class="card">' +
            '<div class="list-toolbar">' +
              '<span class="search-box">' + icon('search') + '<input class="input" id="tl-search" type="text" placeholder="搜索 Topic…（忽略大小写子串）" value="' + esc(st.search) + '" /></span>' +
              '<label class="chk"><input type="checkbox" id="tl-internal"' + (showInternal ? ' checked' : '') + ' /> 显示内部 Topic</label>' +
              '<span class="muted">内部 Topic 默认隐藏（BR-B02）</span>' +
              '<span class="dv-spacer"></span>' +
              '<span class="dv-count" id="tl-count"></span>' +
            '</div>' +
            '<div id="tl-table-wrap" class="table-wrap">' + topicsTableHtml(tab) + '</div>' +
          '</div>' +
        '</div>'
      );
    },
    bind(tab, ws) {
      const st = tab.state;
      const root = ws.firstElementChild;
      root.addEventListener('click', async (e) => {
        const b = e.target.closest('[data-act],[data-open],[data-send]');
        if (b) {
          if (b.dataset.act === 'create') { KM.openCreateTopicDialog(tab.connId); return; }
          if (b.dataset.act === 'refresh') { KM.Views['topics-list'].refresh(tab); return; }
          if (b.dataset.open) { KM.openTab({ connId: tab.connId, kind: 'topic-data', subject: b.dataset.open }); return; }
          if (b.dataset.send) { KM.openSendDialog({ connId: tab.connId, topic: b.dataset.send, partition: null }); return; }
        }
        const row = e.target.closest('tr[data-name]');
        if (row) { st.selectedName = row.dataset.name; paintTopicsTable(tab); }
      });
      root.addEventListener('dblclick', (e) => {
        const row = e.target.closest('tr[data-name]');
        if (row) KM.openTab({ connId: tab.connId, kind: 'topic-data', subject: row.dataset.name });
      });
      const search = root.querySelector('#tl-search');
      search.addEventListener('input', () => {
        st.search = search.value;
        if (st._sTimer) clearTimeout(st._sTimer);
        st._sTimer = setTimeout(() => paintTopicsTable(tab), 100); // 100 ms 防抖（NFR-PERF-03）
      });
      root.querySelector('#tl-internal').addEventListener('change', async (e) => {
        const checked = e.target.checked;
        try {
          KM.state.settings = await A.settings_update({ showInternalTopics: checked });
          KM.renderTree();
          KM.renderStatusbar();
          paintTopicsTable(tab);
        } catch (err) { KM.toast('更新设置失败：' + (err && err.message ? err.message : err), 'error'); }
      });
    },
  };

  // ===========================================================================
  // Brokers 列表（P-03）
  // ===========================================================================
  function brokersHtml(tab) {
    const st = tab.state;
    const c = KM.state.clusters[tab.connId] || {};
    if (st.loading || !c.brokers) {
      return '<table class="table"><thead><tr><th style="width:110px">Broker ID</th><th>Host</th><th style="width:100px">Port</th><th style="width:130px">Rack</th></tr></thead><tbody>' + skeletonRows(4) + '</tbody></table>';
    }
    if (!c.brokers.length) return emptyState('server', '没有 Broker 信息', '集群返回的 Broker 列表为空。');
    return '<table class="table clickable-rows"><thead><tr><th style="width:110px">Broker ID</th><th>Host</th><th style="width:100px">Port</th><th style="width:130px">Rack</th></tr></thead><tbody>' +
      c.brokers.map((b) =>
        '<tr' + (st.highlight === b.id ? ' class="selected"' : '') + '>' +
          '<td class="mono">' + b.id + '</td><td class="mono">' + esc(b.host) + '</td><td class="mono">' + b.port + '</td><td class="mono">' + (b.rack == null ? '-' : esc(b.rack)) + '</td>' +
        '</tr>'
      ).join('') + '</tbody></table>';
  }

  KM.Views['brokers-list'] = {
    init(tab, params) { return { loading: true, highlight: params && params.highlight != null ? Number(params.highlight) : null }; },
    onParams(tab, params) {
      if (params && params.highlight != null) tab.state.highlight = Number(params.highlight);
      if (isActive(tab)) KM.renderWorkspace();
    },
    async onOpen(tab) {
      try { await KM.ensureBrokers(tab.connId); } catch (e) { KM.toast('加载 Brokers 失败：' + (e && e.message ? e.message : e), 'error'); }
      tab.state.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
    },
    async refresh(tab) {
      tab.state.loading = true;
      if (isActive(tab)) KM.renderWorkspace();
      try { await KM.ensureBrokers(tab.connId, true); KM.toast('Brokers 列表已刷新'); } catch (e) { KM.toast('刷新失败：' + (e && e.message ? e.message : e), 'error'); }
      tab.state.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
      KM.renderStatusbar();
    },
    render(tab) {
      const c = KM.connById(tab.connId);
      return (
        '<div class="view page">' +
          '<div class="view-head">' +
            '<div class="view-title-wrap"><h1 class="view-title">' + icon('server') + ' Brokers</h1>' +
            '<div class="view-sub">连接 ' + esc(c ? c.name : tab.connId) + ' · 手动刷新（BR-B03）· Rack 不可得时显示 "-"（A6）</div></div>' +
            '<div class="view-actions"><button type="button" class="btn" data-act="refresh">' + icon('refresh') + ' 刷新</button></div>' +
          '</div>' +
          '<div class="card"><div class="table-wrap" id="bl-table-wrap">' + brokersHtml(tab) + '</div></div>' +
        '</div>'
      );
    },
    bind(tab, ws) {
      const root = ws.firstElementChild;
      root.addEventListener('click', (e) => {
        const b = e.target.closest('[data-act="refresh"]');
        if (b) KM.Views['brokers-list'].refresh(tab);
      });
    },
  };

  // ===========================================================================
  // Topic Properties（P-03：属性 / 分区 + 内容类型本地设置）
  // ===========================================================================
  function contentTypes(sel) {
    return [['auto', '自动（默认）'], ['hex', 'Hex'], ['string', 'String'], ['json', 'JSON']].map(([v, lb]) =>
      '<option value="' + v + '"' + (sel === v ? ' selected' : '') + '>' + lb + '</option>'
    ).join('');
  }

  function propsInnerHtml(tab) {
    const st = tab.state;
    const props = st.props;
    const dirty = st.draftKey !== st.prefs.keyContentType || st.draftValue !== st.prefs.valueContentType;
    const configRows = (props.configs || []).map((c) =>
      '<tr><td class="mono">' + esc(c.name) + '</td><td class="mono">' + esc(c.value == null ? '-' : c.value) + '</td>' +
      '<td>' + (c.isDefault ? '<span class="badge gray">默认</span>' : '<span class="badge blue">自定义</span>') + '</td>' +
      '<td>' + (c.readOnly ? '只读' : '-') + '</td></tr>'
    ).join('');
    return (
      '<div class="card prop-card">' +
        '<h3 class="card-title">基本信息</h3>' +
        '<div class="kv-grid">' +
          '<div><span class="k">Topic 名称</span><span class="v mono">' + esc(props.name) + '</span></div>' +
          '<div><span class="k">内部 Topic</span><span class="v">' + (props.internal ? '是（仅显示内部 Topic 时可见）' : '否') + '</span></div>' +
          '<div><span class="k">分区数</span><span class="v mono">' + props.partitionCount + '</span></div>' +
          '<div><span class="k">副本数</span><span class="v mono">' + props.replicationFactor + '</span></div>' +
          '<div><span class="k">所属连接</span><span class="v">' + esc(KM.connName(tab.connId)) + '</span></div>' +
        '</div>' +
      '</div>' +
      '<div class="card prop-card">' +
        '<h3 class="card-title">内容类型（本地设置）<span class="badge gray">TOPIC-05 · P0</span></h3>' +
        '<div class="form-row">' +
          '<label class="field-inline">Key 格式 <select class="select" id="tp-key">' + contentTypes(st.draftKey) + '</select></label>' +
          '<label class="field-inline">Value 格式 <select class="select" id="tp-val">' + contentTypes(st.draftValue) + '</select></label>' +
          '<button type="button" class="btn primary" id="tp-save"' + (dirty && !st.saving ? '' : ' disabled') + '>' + (st.saving ? icon('refresh', 'spin') + ' 保存中…' : icon('save') + ' 保存内容类型') + '</button>' +
          (dirty ? '<span class="dirty-dot">未保存</span>' : '<span class="muted">已与本地偏好一致</span>') +
        '</div>' +
        '<p class="hint">仅本地保存（topic-prefs.json），不修改 Broker 端 Topic 配置；按「连接 + Topic」维度持久化（BR-T05 / TOPIC-05）。设置后 Data 页列表预览与详情默认格式随之变化；Schema 格式（P1）需关联 Schema Registry 后可用（BR-R04）。</p>' +
      '</div>' +
      '<div class="card prop-card">' +
        '<div class="card-head"><h3 class="card-title">Topic 配置项 <span class="badge gray">只读</span></h3><span class="muted">名称 / 值 / 来源（默认 · 自定义）/ 只读</span></div>' +
        '<div class="table-wrap"><table class="table"><thead><tr><th style="width:230px">名称</th><th>值</th><th style="width:100px">来源</th><th style="width:80px">只读</th></tr></thead><tbody>' + configRows + '</tbody></table></div>' +
      '</div>' +
      '<div class="card prop-card">' +
        '<h3 class="card-title">操作</h3>' +
        '<div class="row-actions"><button type="button" class="btn" data-act="refresh">' + icon('refresh') + ' 刷新</button>' +
        '<span class="muted">Delete Records、删除 Topic 属于 P1 功能，本 MVP 原型不提供入口（02 §5.1）；Edit Topic 配置 / 增加分区为 P2。</span></div>' +
      '</div>'
    );
  }

  function partitionsInnerHtml(tab) {
    const st = tab.state;
    const parts = st.partitions || [];
    const total = parts.reduce((a, p) => { try { return a + BigInt(p.logEnd) - BigInt(p.logStart); } catch (e) { return a; } }, 0n);
    return (
      '<div class="card prop-card">' +
        '<div class="card-head"><h3 class="card-title">Partitions <span class="badge gray">BROWSE-05</span></h3>' +
        '<span class="muted">共 ' + parts.length + ' 个分区 · 约 ' + total.toString() + ' 条 · 单击行打开该分区 Data 页</span></div>' +
        '<p class="hint">「约消息数」= End − Start（含控制记录 / 空洞的近似值，BR-B04）；大小不可得时显示 "-"（A6）。</p>' +
        '<div class="table-wrap"><table class="table clickable-rows">' +
          '<thead><tr><th>Partition</th><th>Leader</th><th>Replicas</th><th>ISR</th><th>Start Offset</th><th>End Offset</th><th>约消息数</th><th>大小</th></tr></thead>' +
          '<tbody>' + parts.map((p) =>
            '<tr data-partition="' + p.partition + '" tabindex="0"><td class="mono"><b>' + p.partition + '</b></td>' +
            '<td class="mono">' + (p.leader == null ? '-' : p.leader) + '</td>' +
            '<td class="mono">[' + p.replicas.join(', ') + ']</td>' +
            '<td class="mono">[' + p.isr.join(', ') + ']</td>' +
            '<td class="mono">' + esc(p.logStart) + '</td><td class="mono">' + esc(p.logEnd) + '</td>' +
            '<td class="mono">约 ' + (() => { try { return (BigInt(p.logEnd) - BigInt(p.logStart)).toString(); } catch (e) { return '-'; } })() + '</td>' +
            '<td class="mono">' + (p.sizeBytes == null ? '-' : KM.fmtBytes(p.sizeBytes)) + '</td></tr>'
          ).join('') + '</tbody></table></div>' +
      '</div>'
    );
  }

  KM.Views['topic-properties'] = {
    init(tab, params) {
      return {
        inner: params && params.inner === 'partitions' ? 'partitions' : 'properties',
        loading: true, loadingError: null,
        props: null, partitions: null,
        prefs: { keyContentType: 'auto', valueContentType: 'auto' },
        draftKey: 'auto', draftValue: 'auto', saving: false,
      };
    },
    onParams(tab, params) {
      if (params && (params.inner === 'partitions' || params.inner === 'properties')) tab.state.inner = params.inner;
    },
    async onOpen(tab) { await KM.Views['topic-properties'].reload(tab, false); },
    async reload(tab, force) {
      const st = tab.state;
      st.loadingError = null;
      try {
        const [props, parts, prefs] = await Promise.all([
          KM.ensureProps(tab.connId, tab.subject, !!force),
          KM.ensurePartitions(tab.connId, tab.subject, !!force),
          KM.ensurePrefs(tab.connId, tab.subject, !!force),
        ]);
        st.props = props; st.partitions = parts; st.prefs = prefs;
        st.draftKey = prefs.keyContentType; st.draftValue = prefs.valueContentType;
      } catch (e) {
        st.loadingError = e;
      }
      st.loading = false;
      if (isActive(tab)) KM.renderWorkspace();
    },
    refresh(tab) {
      KM.Views['topic-properties'].reload(tab, true).then(() => {
        if (!tab.state.loadingError) KM.toast('Topic 属性已刷新');
      });
    },
    render(tab) {
      const st = tab.state;
      const props = st.props;
      const titleBadges = props
        ? (props.internal ? '<span class="badge amber">内部 Topic</span>' : '') + '<span class="badge gray">' + props.partitionCount + ' 分区</span><span class="badge gray">' + props.replicationFactor + ' 副本</span>'
        : '';
      let body;
      if (st.loading) {
        body = '<div class="card"><div class="loading-block">' + icon('refresh', 'spin') + ' 正在读取 Topic 属性与分区信息…</div></div>';
      } else if (st.loadingError) {
        const e = st.loadingError;
        body = '<div class="banner error"><div class="banner-main">' + icon('warning') + ' <b>加载失败：' + esc(e.message || '未知错误') + '</b>' + (e.hint ? '<div class="banner-sub">建议：' + esc(e.hint) + '</div>' : '') + '</div><div class="banner-actions"><button type="button" class="btn sm" data-act="refresh">' + icon('refresh') + ' 重试</button></div></div>';
      } else {
        body = st.inner === 'partitions' ? partitionsInnerHtml(tab) : propsInnerHtml(tab);
      }
      return (
        '<div class="view page" id="tp-root">' +
          '<div class="view-head">' +
            '<div class="view-title-wrap"><h1 class="view-title">' + icon('topic') + ' <span class="mono">' + esc(tab.subject) + '</span> ' + titleBadges + '</h1>' +
            '<div class="view-sub">Topic Properties · 连接 ' + esc(KM.connName(tab.connId)) + '</div></div>' +
            '<div class="view-actions"><button type="button" class="btn" data-act="refresh">' + icon('refresh') + ' 刷新</button></div>' +
          '</div>' +
          '<div class="subtabs" role="tablist">' +
            '<button type="button" class="subtab' + (st.inner === 'properties' ? ' active' : '') + '" data-inner="properties" role="tab" aria-selected="' + (st.inner === 'properties') + '">属性 Properties</button>' +
            '<button type="button" class="subtab' + (st.inner === 'partitions' ? ' active' : '') + '" data-inner="partitions" role="tab" aria-selected="' + (st.inner === 'partitions') + '">分区 Partitions' + (st.partitions ? ' (' + st.partitions.length + ')' : '') + '</button>' +
          '</div>' +
          '<div class="prop-body" id="tp-body">' + body + '</div>' +
        '</div>'
      );
    },
    bind(tab, ws) {
      const st = tab.state;
      const root = ws.firstElementChild;
      root.addEventListener('click', async (e) => {
        const inner = e.target.closest('[data-inner]');
        if (inner) { st.inner = inner.dataset.inner; KM.renderWorkspace(); return; }
        const act = e.target.closest('[data-act]');
        if (act) {
          if (act.dataset.act === 'refresh') KM.Views['topic-properties'].refresh(tab);
          return;
        }
        const row = e.target.closest('tr[data-partition]');
        if (row) KM.openTab({ connId: tab.connId, kind: 'partition-data', subject: tab.subject, partition: Number(row.dataset.partition) });
      });
      root.addEventListener('keydown', (e) => {
        if (e.key === 'Enter') {
          const row = e.target.closest && e.target.closest('tr[data-partition]');
          if (row) KM.openTab({ connId: tab.connId, kind: 'partition-data', subject: tab.subject, partition: Number(row.dataset.partition) });
        }
      });
      const keySel = root.querySelector('#tp-key');
      const valSel = root.querySelector('#tp-val');
      if (keySel) keySel.addEventListener('change', () => { st.draftKey = keySel.value; updateSaveBtn(); });
      if (valSel) valSel.addEventListener('change', () => { st.draftValue = valSel.value; updateSaveBtn(); });
      function updateSaveBtn() {
        const btn = root.querySelector('#tp-save');
        if (!btn) return;
        const dirty = st.draftKey !== st.prefs.keyContentType || st.draftValue !== st.prefs.valueContentType;
        btn.disabled = !dirty || st.saving;
      }
      const saveBtn = root.querySelector('#tp-save');
      if (saveBtn) {
        saveBtn.addEventListener('click', async () => {
          if (st.saving) return;
          st.saving = true;
          KM.renderWorkspace();
          try {
            const prefs = { keyContentType: st.draftKey, valueContentType: st.draftValue };
            await A.topic_prefs_save(tab.connId, tab.subject, prefs);
            st.prefs = prefs;
            KM.setPrefs(tab.connId, tab.subject, prefs);
            // 同步同 Topic 已打开的 Data 页（预取偏好 + 重绘）
            KM.state.tabs.forEach((t) => {
              if (t.connId === tab.connId && t.subject === tab.subject && (t.kind === 'topic-data' || t.kind === 'partition-data')) {
                t.state.prefs = prefs;
              }
            });
            st.saving = false;
            KM.renderWorkspace();
            KM.toast('内容类型偏好已保存（本地 topic-prefs.json），Data 页已同步', 'success');
          } catch (err) {
            st.saving = false;
            KM.renderWorkspace();
            KM.toast('保存失败：' + (err && err.message ? err.message : err), 'error');
          }
        });
      }
    },
  };
})();
