// 轻量 CDP 冒烟测试：连接 headless Chrome，执行真实点击/输入并断言 DOM。
const PORT = process.env.KM_CDP_PORT || '9333';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  let targets = [];
  for (let i = 0; i < 40; i++) {
    try {
      const r = await fetch('http://127.0.0.1:' + PORT + '/json/list');
      targets = await r.json();
      if (targets.some((t) => t.type === 'page')) break;
    } catch (e) { /* retry */ }
    await sleep(300);
  }
  const page = targets.find((t) => t.type === 'page');
  if (!page) throw new Error('no page target');
  const ws = new WebSocket(page.webSocketDebuggerUrl);
  await new Promise((res, rej) => { ws.onopen = res; ws.onerror = rej; });
  let id = 0;
  const pending = new Map();
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && pending.has(msg.id)) { pending.get(msg.id)(msg); pending.delete(msg.id); }
  };
  function send(method, params) {
    return new Promise((res) => { const i = ++id; pending.set(i, res); ws.send(JSON.stringify({ id: i, method, params })); });
  }
  async function js(expression) {
    const r = await send('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true });
    if (r.result && r.result.exceptionDetails) {
      const d = r.result.exceptionDetails;
      throw new Error('page exception: ' + (d.exception && d.exception.description ? d.exception.description : d.text));
    }
    return r.result && r.result.result ? r.result.result.value : undefined;
  }
  async function until(expr, timeoutMs, label) {
    const t0 = Date.now();
    while (Date.now() - t0 < (timeoutMs || 5000)) {
      try { if (await js(expr)) return true; } catch (e) { /* retry */ }
      await sleep(100);
    }
    throw new Error('timeout waiting for: ' + (label || expr));
  }
  async function setVal(sel, v) {
    await js(`(() => { const el = document.querySelector(${JSON.stringify(sel)}); if (!el) throw new Error('no element ${sel}'); el.focus(); el.value = ${JSON.stringify(v)}; el.dispatchEvent(new Event('input', {bubbles:true})); el.dispatchEvent(new Event('change', {bubbles:true})); return true; })()`);
  }
  const results = [];
  function ok(name) { results.push('PASS ' + name); console.log('PASS ' + name); }
  function assert(cond, name) { if (!cond) throw new Error('ASSERT FAIL: ' + name); ok(name); }

  // 1. boot
  await until(`window.KM && window.KM.state.connStatus.c1 && window.KM.state.connStatus.c1.status === 'connected' && window.KM.state.clusters.c1 && window.KM.state.clusters.c1.topics && window.KM.state.clusters.c1.topics.length > 0`, 10000, 'boot connected');
  ok('boot: c1 connected & metadata prefetched');

  // 2. open Data view via hash & auto fetch
  await js(`location.hash = '#/topic/c1/orders.events/data?auto=1'`);
  await until(`document.querySelectorAll('#dv-list tbody tr').length === 24`, 8000, 'data rows 24');
  ok('data view: auto fetch 24 rows');
  assert((await js(`document.querySelector('#dv-count').textContent`)) === '共 24 条', 'count = 共 24 条');

  // 3. select JSON row & switch to JSON format
  await js(`document.querySelector('#dv-list tbody tr[data-row="3"]').click()`);
  await until(`[...document.querySelectorAll('#dv-detail .viewer-pre')].some(p => p.textContent.includes('orderId')) && [...document.querySelectorAll('#dv-detail .seg-btn')].some(b => b.dataset.scope === 'value' && b.dataset.fmt === 'json')`, 5000, 'detail rendered');
  await js(`[...document.querySelectorAll('#dv-detail .seg-btn')].filter(b => b.dataset.scope === 'value' && b.dataset.fmt === 'json')[0].click()`);
  await until(`document.querySelector('#dv-detail .viewer-pre') && [...document.querySelectorAll('#dv-detail .viewer-pre')].some(p => p.textContent.includes('"orderId"')) && [...document.querySelectorAll('#dv-detail .seg-btn.active')].some(b => b.dataset.scope === 'value' && b.dataset.fmt === 'json')`, 4000, 'json pretty');
  ok('detail: JSON pretty format active');

  // 4. filter: substring
  await setVal('#dv-query', 'order-1001');
  await until(`document.querySelector('#dv-count').textContent === '命中 3 / 24 条'`, 4000, 'filter order-1001');
  assert((await js(`document.querySelectorAll('#dv-list tbody tr').length`)) === 3, 'filter rows = 3');

  // 5. filter: invalid regex keeps previous
  await js(`document.querySelector('#dv-mode input[value="regex"]').click()`);
  await sleep(250);
  await setVal('#dv-query', '\\\\(');
  await until(`!document.querySelector('#dv-filter-error').classList.contains('hidden')`, 4000, 'invalid regex error');
  assert((await js(`document.querySelector('#dv-count').textContent`)) === '命中 3 / 24 条', 'invalid regex keeps previous count 3/24');

  // 6. clear filter, open send dialog, send single with FAIL -> error
  await js(`document.querySelector('[data-act="clear-filter"]').click()`);
  await until(`document.querySelector('#dv-count').textContent === '共 24 条'`, 3000, 'clear filter');
  await js(`document.querySelector('[data-act="open-send"]').click()`);
  await until(`document.querySelector('#send-root')`, 4000, 'send dialog open');
  await setVal('#sk-text', 'order-9999');
  await setVal('#sv-text', 'value with FAIL');
  await js(`document.querySelector('#send-go').click()`);
  await until(`document.querySelector('#send-result .result-box.fail') && document.querySelector('#send-result .result-box.fail').textContent.includes('authorization_failed')`, 4000, 'single send fail');
  ok('send single: FAIL -> authorization_failed result');

  // 7. send success -> offset 1010, stale banner in data view
  await setVal('#sv-text', '{"orderId":9999,"status":"CREATED"}');
  await js(`document.querySelector('#send-go').click()`);
  await until(`document.querySelector('#send-result .result-box.ok') && document.querySelector('#send-result .result-box.ok').textContent.includes('Offset 1010')`, 4000, 'single send ok 1010');
  ok('send single: success partition/offset 1010');
  await js(`document.querySelector('[data-cancel]').click()`);
  await until(`document.querySelector('#dv-notices .banner') && document.querySelector('#dv-notices').textContent.includes('有新发送的消息')`, 3000, 'stale banner');
  ok('data view: stale banner after send (BR-S07)');

  // 8. filter decimal via regex after refresh? re-pull: row count should be 25 now with new message
  await js(`document.querySelector('#dv-pull').click()`);
  await until(`document.querySelectorAll('#dv-list tbody tr').length === 25`, 5000, 're-pull 25 rows');
  ok('re-pull shows 25 rows after send');

  // 9. cancel pull keeps previous rows + banner
  await js(`document.querySelector('#dv-pull').click()`);
  await sleep(120);
  await js(`document.querySelector('#dv-cancel').click()`);
  await until(`document.querySelector('#dv-notices').textContent.includes('已取消拉取')`, 4000, 'cancelled banner');
  assert((await js(`document.querySelectorAll('#dv-list tbody tr').length`)) === 25, 'cancel keeps previous 25 rows');
  ok('cancel: keeps previous results');

  // 10. from_offset out of range -> empty state (partition-level route)
  await js(`location.hash = '#/partition/c1/orders.events/0/data?auto=1&pos=from_offset&offset=2000'`);
  await until(`document.querySelector('#dv-list .empty-title') && document.querySelector('#dv-list .empty-title').textContent.includes('没有消息')`, 8000, 'partition from_offset empty');
  ok('partition from_offset 2000: empty state + notice');
  const noticeText = await js(`document.querySelector('#dv-notices').textContent`);
  assert(noticeText.includes('offset 2000 无消息'), 'out-of-range notice shown');

  // 11. connection dialog: bad-host -> dns failure, then success & save
  await js(`location.hash = '#/dialog/connection'`);
  await until(`document.querySelector('#conn-form')`, 4000, 'conn dialog');
  await setVal('#cf-name', '冒烟测试集群');
  await setVal('#cf-bootstrap', 'bad-host:9092');
  await js(`document.querySelector('#cf-test').click()`);
  await until(`document.querySelector('#cf-test-box.failed') && document.querySelector('#cf-test-box').textContent.includes('无法解析主机')`, 5000, 'dns failure');
  ok('connection test: bad-host -> dns_failure');
  await setVal('#cf-bootstrap', 'localhost:9092');
  await js(`document.querySelector('#cf-test').click()`);
  await until(`document.querySelector('#cf-test-box.ok') && document.querySelector('#cf-test-box').textContent.includes('3 个 Broker')`, 5000, 'test ok');
  ok('connection test: success ok');
  await js(`document.querySelector('#cf-save').click()`);
  await until(`document.querySelector('#tree').textContent.includes('冒烟测试集群')`, 5000, 'new conn in tree');
  ok('connection save: new node in tree');

  // 12. create topic: existing name -> server error, then new name -> ok & properties tab
  await js(`location.hash = '#/dialog/create-topic'`);
  await until(`document.querySelector('#ct-form')`, 4000, 'create topic dialog');
  await setVal('#ct-name', 'orders.events');
  await js(`document.querySelector('#ct-submit').click()`);
  await until(`document.querySelector('#ct-server-err') && !document.querySelector('#ct-server-err').classList.contains('hidden') && document.querySelector('#ct-server-err').textContent.includes('TOPIC_ALREADY_EXISTS')`, 5000, 'topic exists error');
  ok('create topic: existing -> TOPIC_ALREADY_EXISTS keeps form');
  await setVal('#ct-name', 'smoke.topic');
  await setVal('#ct-parts', '2');
  await js(`document.querySelector('#ct-submit').click()`);
  await until(`document.querySelector('#workspace') && document.querySelector('#workspace').textContent.includes('smoke.topic') && document.querySelector('.subtab.active') && document.querySelector('.subtab.active').textContent.includes('属性')`, 6000, 'new topic props tab');
  ok('create topic: success opens Properties tab');
  assert((await js(`document.querySelector('#tree') !== null`)) === true, 'tree alive after create');

  // 13. group detail: members tab
  await js(`location.hash = '#/group/c1/g-order-consumer'`);
  await until(`document.querySelector('#gd-body') && document.querySelector('#gd-body').textContent.includes('g-order-consumer') === false && document.querySelectorAll('#gd-body table tbody tr').length >= 6`, 6000, 'group detail');
  await js(`[...document.querySelectorAll('#gd-body [data-inner]')].filter(b => b.dataset.inner === 'members')[0].click()`);
  await until(`document.querySelector('#gd-body').textContent.includes('order-service-1') && document.querySelector('#gd-body').textContent.includes('orders.events: 0, 1')`, 4000, 'members tab');
  ok('group detail: members tab shows assignments');

  // 14. settings: change defaultFetchCount -> 50, save, open new data tab sees 50
  await js(`location.hash = '#/dialog/settings'`);
  await until(`document.querySelector('#settings-form')`, 4000, 'settings dialog');
  await setVal('#st-fetch', '50');
  await js(`document.querySelector('#st-save').click()`);
  await until(`!document.querySelector('#settings-form') && document.querySelector('#toasts').textContent.includes('设置已保存')`, 5000, 'settings saved');
  const fetchCount = await js(`window.KM.state.settings.defaultFetchCount`);
  assert(fetchCount === 50, 'settings saved defaultFetchCount=50');

  // 15. batch send validation + progress + retry
  await js(`location.hash = '#/dialog/send?topic=orders.events&mode=batch'`);
  await until(`document.querySelector('#sb-text')`, 4000, 'batch dialog');
  await setVal('#sb-text', 'k1,v1\nk2,value with FAIL\nk3,v3');
  await until(`document.querySelector('#sb-validation') && document.querySelector('#sb-validation').textContent.includes('3 行有效')`, 4000, 'batch valid 3');
  await js(`document.querySelector('#send-go').click()`);
  await until(`document.querySelector('#send-result') && document.querySelector('#send-result').textContent.includes('成功 2') && document.querySelector('#send-result').textContent.includes('失败 1')`, 6000, 'batch partial result');
  ok('batch: partial failure 2/1');
  await js(`document.querySelector('[data-retry-batch]').click()`);
  await until(`document.querySelector('#send-result').textContent.includes('新增成功 1') && document.querySelector('#send-result').textContent.includes('仍失败 0')`, 6000, 'batch retry ok');
  ok('batch: retry failed line succeeds');
  await js(`document.querySelector('[data-cancel]').click()`);

  // 16. tree → connect c2 (SASL_SSL)
  await js(`document.querySelector('#tree [data-tree-act="connect"][data-id="c2"]').click()`);
  await until(`window.KM.state.connStatus.c2 && window.KM.state.connStatus.c2.status === 'connected' && window.KM.state.clusters.c2.topics && window.KM.state.clusters.c2.topics.length === 4`, 8000, 'c2 connected with topics');
  ok('tree connect: c2 connected & 4 topics prefetched');

  // 17. topic prefs: value -> hex, save, data view list uses hex preview
  await js(`location.hash = '#/topic/c1/orders.events/properties'`);
  await until(`document.querySelector('#tp-val')`, 6000, 'props tab');
  await setVal('#tp-val', 'hex');
  await until(`document.querySelector('#tp-save') && !document.querySelector('#tp-save').disabled`, 2000, 'save prefs enabled');
  await js(`document.querySelector('#tp-save').click()`);
  await until(`document.querySelector('#toasts').textContent.includes('内容类型偏好已保存')`, 4000, 'prefs saved toast');
  await js(`location.hash = '#/topic/c1/orders.events/data?auto=1'`);
  await until(`document.querySelectorAll('#dv-list tbody tr').length === 28`, 8000, 're-pull 28 rows after sends');
  const vpref = await js(`window.KM.activeTab().state.prefs.valueContentType`);
  assert(vpref === 'hex', 'data tab synced prefs valueContentType=hex');
  const firstValCell = await js(`document.querySelector('#dv-list tbody tr .col-v .cell-ell').textContent`);
  assert(/^7B/.test(firstValCell), 'hex pref affects list value preview (starts with 7B = "{")');

  // 18. save raw bytes dialog
  await js(`location.hash = '#/topic/c1/orders.events/data?auto=1&select=0:1001'`);
  await until(`document.querySelector('#dv-detail [data-act="save"][data-scope="value"]')`, 6000, 'detail loaded for save');
  await js(`document.querySelector('#dv-detail [data-act="save"][data-scope="value"]').click()`);
  await until(`document.querySelector('#sv-path')`, 3000, 'save dialog');
  await js(`document.querySelector('#sv-do').click()`);
  await until(`document.querySelector('#toasts').textContent.includes('已保存原始字节')`, 4000, 'save toast');
  assert((await js(`document.querySelector('#toasts').textContent.includes('orders.events-0-1001-value.bin')`)) === true, 'save path uses default filename');

  // 19. delete the smoke-test connection via tree action + confirm
  const smokeId = await js(`(window.KM.state.connections.find(c => c.name === '冒烟测试集群') || {}).id`);
  await js(`document.querySelector('#tree [data-tree-act="delete"][data-id="${smokeId}"]').click()`);
  await until(`document.querySelector('.confirm-body')`, 3000, 'delete confirm');
  await js(`document.querySelector('[data-ok]').click()`);
  await until(`!window.KM.state.connections.some(c => c.name === '冒烟测试集群')`, 4000, 'connection removed');
  ok('delete connection: confirm -> removed');

  console.log('\nALL PASS: ' + results.length);
  ws.close();
}
main().catch((e) => { console.error('FAILED: ' + e.message); process.exit(1); });
