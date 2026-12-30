/*
 * Kafka Monitor 交互原型 · 对话框
 *  - P-02 连接管理对话框（新建 / 编辑；Test 状态机 idle → testing → ok | failed）
 *  - P-05 发送消息对话框（单条 / 批量；本地校验；进度；部分失败与重试失败项）
 *  - P-07 创建 Topic 对话框
 *  - P-08 全局设置对话框
 *  - 保存原始字节（MSG-08）、演示指南
 */
(function () {
  'use strict';

  const KM = window.KM;
  const A = window.KmMockApi;
  const icon = KM.icon;
  const esc = KM.esc;
  const encLen = (s) => new TextEncoder().encode(String(s == null ? '' : s)).length;
  function debounce(fn, ms) {
    let t = null;
    return function () { const args = arguments; if (t) clearTimeout(t); t = setTimeout(() => { t = null; fn.apply(null, args); }, ms); };
  }

  // ===========================================================================
  // P-02 连接管理对话框
  // ===========================================================================
  function openConnectionDialog(existing) {
    const isEdit = !!existing;
    const summary = isEdit ? (KM.state.connections.find((c) => c.id === existing.id) || {}) : {};
    const hasStoredPw = isEdit && !!summary.hasSaslPassword;
    const hasStoredKeyPw = isEdit && !!summary.hasSslKeyPassword;
    const d = existing || {
      name: '', bootstrapServers: '', securityProtocol: 'PLAINTEXT', note: '',
      sasl: { mechanism: 'PLAIN', username: '' },
      tls: { caPath: '', clientCertPath: '', clientKeyPath: '', verifyHostname: true },
    };
    const sasl = d.sasl || { mechanism: 'PLAIN', username: '' };
    const tls = d.tls || { caPath: '', clientCertPath: '', clientKeyPath: '', verifyHostname: true };
    const test = { status: 'idle', result: null };
    let saving = false;

    const bodyHtml = `
      <div class="form" id="conn-form">
        <div class="form-grid">
          <label class="field"><span class="field-label">连接名称 <b class="req">*</b></span>
            <input class="input" id="cf-name" value="${esc(d.name)}" placeholder="如 本地开发集群" />
            <span class="err" data-err="name"></span>
          </label>
          <label class="field"><span class="field-label">备注</span>
            <input class="input" id="cf-note" value="${esc(d.note || '')}" placeholder="可选" />
          </label>
        </div>
        <label class="field"><span class="field-label">Bootstrap Servers <b class="req">*</b></span>
          <input class="input mono" id="cf-bootstrap" value="${esc(d.bootstrapServers)}" placeholder="host1:9092,host2:9092" />
          <span class="err" data-err="bootstrapServers"></span>
          <span class="hint">host:port，逗号分隔，端口必填（IPv6 如 [::1]:9092）；Kafka 版本自动（ApiVersions 协商，支持 0.11+，02 A1）</span>
        </label>
        <label class="field"><span class="field-label">安全协议</span>
          <select class="select" id="cf-protocol" style="max-width:260px">
            <option value="PLAINTEXT"${d.securityProtocol === 'PLAINTEXT' ? ' selected' : ''}>PLAINTEXT</option>
            <option value="SSL"${d.securityProtocol === 'SSL' ? ' selected' : ''}>SSL</option>
            <option value="SASL_PLAINTEXT"${d.securityProtocol === 'SASL_PLAINTEXT' ? ' selected' : ''}>SASL_PLAINTEXT</option>
            <option value="SASL_SSL"${d.securityProtocol === 'SASL_SSL' ? ' selected' : ''}>SASL_SSL</option>
          </select>
          <span class="hint">按协议显示对应配置区（BR-C04）：PLAINTEXT 无认证；SSL 仅 TLS；SASL_PLAINTEXT / SASL_SSL 需 SASL 机制</span>
        </label>

        <div class="section" id="sec-sasl">
          <div class="section-title">SASL 认证</div>
          <div class="form-grid three">
            <label class="field"><span class="field-label">机制</span>
              <select class="select" id="cf-mech">
                <option value="PLAIN"${sasl.mechanism === 'PLAIN' ? ' selected' : ''}>PLAIN</option>
                <option value="SCRAM-SHA-256"${sasl.mechanism === 'SCRAM-SHA-256' ? ' selected' : ''}>SCRAM-SHA-256</option>
                <option value="SCRAM-SHA-512"${sasl.mechanism === 'SCRAM-SHA-512' ? ' selected' : ''}>SCRAM-SHA-512</option>
              </select>
              <span class="err" data-err="saslMechanism"></span>
            </label>
            <label class="field"><span class="field-label">用户名</span>
              <input class="input" id="cf-user" value="${esc(sasl.username || '')}" placeholder="如 svc-kafka-monitor" autocomplete="off" />
              <span class="err" data-err="saslUsername"></span>
            </label>
            <label class="field"><span class="field-label">密码</span>
              <input class="input" id="cf-pass" type="password" placeholder="${hasStoredPw ? '已保存，留空保持不变' : '将存入操作系统凭据库'}" autocomplete="new-password" />
              <span class="err" data-err="saslPassword"></span>
            </label>
          </div>
          <span class="hint">密码仅写入操作系统凭据库（Windows Credential Manager / macOS Keychain / Linux Secret Service），配置文件与日志不落明文（BR-C07 / CONN-12）；凭据库不可用时降级为每次连接输入，禁止明文落盘（BR-C08）。GSSAPI / Kerberos 为 P1，本 MVP 不提供。</span>
        </div>

        <div class="section" id="sec-tls">
          <div class="section-title">TLS / SSL（PEM 格式，02 A2）</div>
          <label class="field"><span class="field-label">CA 证书（信任链，支持自签 CA）</span>
            <span class="input-group"><input class="input mono" id="cf-ca" value="${esc(tls.caPath || '')}" placeholder="C:\\certs\\ca.pem" /><button type="button" class="btn sm" data-pick="ca">选择…</button></span>
          </label>
          <div class="form-grid">
            <label class="field"><span class="field-label">客户端证书（mTLS，可选）</span>
              <span class="input-group"><input class="input mono" id="cf-cert" value="${esc(tls.clientCertPath || '')}" placeholder="C:\\certs\\client.pem" /><button type="button" class="btn sm" data-pick="cert">选择…</button></span>
            </label>
            <label class="field"><span class="field-label">私钥（mTLS，可选）</span>
              <span class="input-group"><input class="input mono" id="cf-key" value="${esc(tls.clientKeyPath || '')}" placeholder="C:\\certs\\client.key" /><button type="button" class="btn sm" data-pick="key">选择…</button></span>
            </label>
          </div>
          <div class="form-grid">
            <label class="field"><span class="field-label">私钥口令（如私钥加密）</span>
              <input class="input" id="cf-keypass" type="password" placeholder="${hasStoredKeyPw ? '已保存，留空保持不变' : '可选'}" autocomplete="new-password" />
            </label>
            <label class="field"><span class="field-label">校验设置</span>
              <label class="chk"><input type="checkbox" id="cf-verify"${tls.verifyHostname !== false ? ' checked' : ''} /> 校验证书链与主机名（默认开启）</label>
            </label>
          </div>
          <span class="err" data-err="clientKeyPath"></span>
          <div class="banner warn sm hidden" id="cf-tls-warn">${icon('warning')} 不安全 TLS：已关闭主机名校验，该连接在树节点中将持续显示警示标记（BR-C05 / EX-04）</div>
          <span class="hint">双向认证（mTLS）需同时提供客户端证书与私钥（BR-C04）；关闭主机名校验需显式勾选。原型中「选择…」为模拟选择文件（填入示例路径，可手工编辑）。</span>
        </div>

        <div class="p1-row" title="高级客户端属性（如 request.timeout.ms、fetch.max.bytes）为 P1 能力">${icon('lock')} <span>高级客户端属性（P1，置灰）</span><input class="input" disabled placeholder="P1 版本提供" /></div>

        <div class="test-box" id="cf-test-box"></div>
      </div>`;

    const footerHtml =
      '<button type="button" class="btn" id="cf-test">' + icon('play') + ' 测试连接</button>' +
      '<span class="foot-spacer"></span>' +
      '<button type="button" class="btn" data-cancel>取消</button>' +
      '<button type="button" class="btn primary" id="cf-save">' + icon('save') + ' 保存</button>';

    KM.openModal({
      title: isEdit ? '编辑连接 — ' + d.name : '新建连接',
      width: 680,
      bodyHtml,
      footerHtml,
      onClose() { /* nothing */ },
      onMount(root, close) {
        const $ = (sel) => root.querySelector(sel);
        const protoSel = $('#cf-protocol');
        const verify = $('#cf-verify');

        function collect() {
          const protocol = protoSel.value;
          const draft = {
            id: isEdit ? existing.id : undefined,
            name: $('#cf-name').value.trim(),
            bootstrapServers: $('#cf-bootstrap').value.trim(),
            securityProtocol: protocol,
            note: $('#cf-note').value,
          };
          if (protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL') {
            draft.sasl = { mechanism: $('#cf-mech').value, username: $('#cf-user').value.trim() };
          }
          if (protocol === 'SSL' || protocol === 'SASL_SSL') {
            draft.tls = { caPath: $('#cf-ca').value.trim(), clientCertPath: $('#cf-cert').value.trim(), clientKeyPath: $('#cf-key').value.trim(), verifyHostname: verify.checked };
          }
          const secrets = {};
          if ($('#cf-pass').value) secrets.saslPassword = $('#cf-pass').value;
          if ($('#cf-keypass').value) secrets.sslKeyPassword = $('#cf-keypass').value;
          return { draft, secrets };
        }

        function syncSections() {
          const p = protoSel.value;
          const isSasl = p === 'SASL_PLAINTEXT' || p === 'SASL_SSL';
          const isTls = p === 'SSL' || p === 'SASL_SSL';
          $('#sec-sasl').classList.toggle('hidden', !isSasl);
          $('#sec-tls').classList.toggle('hidden', !isTls);
          $('#cf-tls-warn').classList.toggle('hidden', verify.checked || !isTls);
        }

        function clearErrors() {
          root.querySelectorAll('[data-err]').forEach((el) => { el.textContent = ''; });
        }
        function showFieldError(field, message) {
          const el = root.querySelector('[data-err="' + field + '"]');
          if (el) el.textContent = message || '';
          else KM.toast(message || '请检查表单', 'error');
        }

        function renderTestBox() {
          const box = $('#cf-test-box');
          if (test.status === 'idle') {
            box.className = 'test-box idle';
            box.innerHTML = '<span class="muted">测试结果：尚未测试 — 点击「测试连接」验证连通性与认证（与正式连接使用同一连接参数，超时 ' + Math.round(KM.state.settings.connectTimeoutMs / 1000) + 's，BR-C06）</span>';
          } else if (test.status === 'testing') {
            box.className = 'test-box testing';
            box.innerHTML = icon('refresh', 'spin') + ' 正在测试连接…（超时 ' + Math.round(KM.state.settings.connectTimeoutMs / 1000) + 's）';
          } else if (test.status === 'ok') {
            const r = test.result;
            box.className = 'test-box ok';
            box.innerHTML = '<div class="test-ok-title">' + icon('check') + ' 连接成功：' + r.brokerCount + ' 个 Broker' + (r.clusterId ? ' · clusterId ' + esc(r.clusterId) : '') + '（' + r.elapsedMs + ' ms）</div>';
          } else {
            const e = (test.result && test.result.error) || { message: '测试失败' };
            box.className = 'test-box failed';
            let actions = '';
            if (e.code === 'tls_error' && !verify.checked) {
              actions += '<button type="button" class="btn sm" data-tls-bypass>（慎用）关闭主机名校验并重试</button>';
            }
            actions += '<button type="button" class="btn sm" data-retest>' + icon('refresh') + ' 重试</button>';
            box.innerHTML =
              '<div class="test-fail-title">' + icon('warning') + ' ' + esc(e.message) + '</div>' +
              (e.hint ? '<div class="test-fail-hint">建议：' + esc(e.hint) + '</div>' : '') +
              (e.raw ? '<div class="test-fail-raw mono">原始错误：' + esc(e.raw) + ' · ' + esc(e.code || 'unknown') + '</div>' : '') +
              '<div class="test-fail-actions">' + actions + '</div>';
          }
        }

        function updateButtons() {
          const testing = test.status === 'testing';
          const testBtn = $('#cf-test');
          const saveBtn = $('#cf-save');
          testBtn.disabled = testing || saving;
          testBtn.innerHTML = testing ? icon('refresh', 'spin') + ' 测试中…' : icon('play') + ' 测试连接';
          saveBtn.disabled = testing || saving;
          saveBtn.innerHTML = saving ? icon('refresh', 'spin') + ' 保存中…' : icon('save') + ' 保存';
        }

        function resetTestIfNeeded() {
          if (test.status !== 'idle') { test.status = 'idle'; test.result = null; renderTestBox(); updateButtons(); }
        }

        async function runTest() {
          if (test.status === 'testing' || saving) return;
          clearErrors();
          const { draft, secrets } = collect();
          test.status = 'testing'; test.result = null;
          renderTestBox(); updateButtons();
          let res;
          try {
            res = await A.connection_test(draft, secrets);
          } catch (e) {
            res = { ok: false, error: e || { message: '测试失败' } };
          }
          test.result = res;
          test.status = res.ok ? 'ok' : 'failed';
          if (!res.ok && res.error && res.error.field) showFieldError(res.error.field, res.error.message);
          renderTestBox(); updateButtons();
        }

        async function doSave() {
          if (test.status === 'testing' || saving) return;
          clearErrors();
          const { draft, secrets } = collect();
          saving = true; updateButtons();
          try {
            const sum = await A.connection_save(draft, Object.keys(secrets).length ? secrets : undefined);
            KM.state.connections = await A.connections_list();
            try { KM.state.connDetails[sum.id] = await A.connection_get(sum.id); } catch (e) { /* ignore */ }
            if (!KM.state.connStatus[sum.id]) KM.state.connStatus[sum.id] = { status: 'disconnected' };
            saving = false;
            close('saved');
            KM.renderTree(); KM.renderTabs(); KM.renderStatusbar();
            if (KM.activeTab() && KM.activeTab().kind === 'home') KM.renderWorkspace();
            KM.toast('连接「' + sum.name + '」已保存（配置写入 connections.json，凭据写入操作系统凭据库）', 'success');
          } catch (e) {
            saving = false; updateButtons();
            if (e && e.field) showFieldError(e.field, e.message);
            KM.toast('保存失败：' + (e && e.message ? e.message : e), 'error');
          }
        }

        protoSel.addEventListener('change', () => { syncSections(); clearErrors(); resetTestIfNeeded(); });
        verify.addEventListener('change', () => { syncSections(); resetTestIfNeeded(); });
        root.querySelectorAll('.form input, .form select, .form textarea').forEach((el) => {
          el.addEventListener('input', () => { clearErrors(); resetTestIfNeeded(); });
          el.addEventListener('change', () => { clearErrors(); resetTestIfNeeded(); });
        });
        root.addEventListener('click', (e) => {
          const pick = e.target.closest('[data-pick]');
          if (pick) {
            const map = { ca: ['#cf-ca', 'C:\\certs\\corp-ca.pem'], cert: ['#cf-cert', 'C:\\certs\\client.pem'], key: ['#cf-key', 'C:\\certs\\client.key'] };
            const m = map[pick.dataset.pick];
            $(m[0]).value = m[1];
            clearErrors(); resetTestIfNeeded();
            return;
          }
          if (e.target.closest('#cf-test') || e.target.closest('[data-retest]')) { runTest(); return; }
          if (e.target.closest('[data-tls-bypass]')) {
            verify.checked = false; syncSections(); runTest(); return;
          }
          if (e.target.closest('[data-cancel]')) { close('cancel'); return; }
          if (e.target.closest('#cf-save')) { doSave(); }
        });
        root.addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target.tagName === 'INPUT') { e.preventDefault(); runTest(); } });

        syncSections();
        renderTestBox();
        updateButtons();
      },
    });
  }

  // ===========================================================================
  // P-05 发送消息对话框
  // ===========================================================================
  async function openSendDialog(opts) {
    const connId = opts.connId || 'c1';
    const topic = opts.topic;
    const fixed = opts.partition != null;
    if (!topic) { KM.toast('未指定目标 Topic', 'error'); return; }
    let sm = null;
    try {
      const topics = await KM.ensureTopics(connId);
      sm = topics.find((t) => t.name === topic);
    } catch (e) { /* ignore */ }
    if (!sm) { KM.toast('无法打开发送对话框：Topic「' + topic + '」不存在或连接不可用', 'error'); return; }
    const partCount = sm.partitionCount;

    const S = {
      connId, topic, partCount, fixed,
      partition: fixed ? Number(opts.partition) : '',
      mode: opts.mode === 'batch' ? 'batch' : 'single',
      single: {
        keyNull: false, keyFormat: 'string', keyText: '',
        valueNull: false, valueFormat: 'string', valueText: '',
        headers: [],
      },
      batch: { mode: 'key_value', delimiter: ',', keyFormat: 'string', valueFormat: 'string', text: '' },
      validation: { single: { ok: true, errors: [] }, batch: null },
      sending: false,
      progress: { done: 0, total: 0 },
      result: null,
      jobId: null,
    };

    function targetPartition() {
      if (fixed) return S.partition;
      return S.partition === '' ? null : Number(S.partition);
    }
    function singleReq() {
      return {
        job_id: KM.uuid(), connection_id: connId, topic, partition: targetPartition(),
        key: { isNull: S.single.keyNull, format: S.single.keyFormat, text: S.single.keyText },
        value: { isNull: S.single.valueNull, format: S.single.valueFormat, text: S.single.valueText },
        headers: S.single.headers.map((h) => ({ key: h.key, value: { isNull: h.null, format: h.format, text: h.valueText } })),
      };
    }
    function batchReq() {
      return {
        job_id: KM.uuid(), connection_id: connId, topic, partition: targetPartition(),
        mode: S.batch.mode, delimiter: S.batch.delimiter,
        keyFormat: S.batch.keyFormat, valueFormat: S.batch.valueFormat, lines: S.batch.text,
      };
    }

    function byteInfo(format, text) {
      const raw = String(text == null ? '' : text);
      if (format === 'hex') {
        const c = raw.replace(/\s+/g, '');
        if (c.length % 2 !== 0) return { label: '格式错误（奇数位 ' + c.length + '）', bad: true };
        if (!/^[0-9a-fA-F]*$/.test(c)) return { label: '格式错误（非法字符）', bad: true };
        return { label: (c.length / 2) + ' 字节', bad: false };
      }
      return { label: encLen(raw) + ' 字节', bad: false };
    }

    function partitionOptions() {
      if (fixed) return '<option>' + '分区 ' + S.partition + '（固定，来自分区节点）' + '</option>';
      let h = '<option value="">自动（分区器：有 Key 按 Key 哈希，无 Key 默认策略）</option>';
      for (let p = 0; p < partCount; p++) h += '<option value="' + p + '">分区 ' + p + '</option>';
      return h;
    }

    const bodyHtml = `
      <div class="send-dialog" id="send-root">
        <div class="send-top">
          <span class="seg-radio" id="send-mode">
            <label class="chk"><input type="radio" name="send-mode" value="single"${S.mode === 'single' ? ' checked' : ''} /> 单条</label>
            <label class="chk"><input type="radio" name="send-mode" value="batch"${S.mode === 'batch' ? ' checked' : ''} /> 批量</label>
          </span>
          <span class="send-target">目标 Topic：<b class="mono">${esc(topic)}</b></span>
          <label class="field-inline">分区 <select class="select" id="send-part"${fixed ? ' disabled' : ''}>${partitionOptions()}</select></label>
        </div>
        <div class="hint send-target-hint">${fixed ? '从分区节点发起：固定发往该分区，忽略 Key 哈希（BR-S04）。' : '从 Topic / Data 页发起：默认按分区器路由；可显式选择分区（显式分区优先，BR-S04）。'}</div>

        <div id="send-single" class="send-panel">
          <div class="send-field">
            <div class="send-field-head">
              <span class="sf-label">Key</span>
              <label class="chk"><input type="checkbox" id="sk-null" /> Null</label>
              <span class="seg" id="sk-fmt" role="group" aria-label="Key 输入格式">
                <button type="button" class="seg-btn active" data-fmt="string" data-target="key">String</button>
                <button type="button" class="seg-btn" data-fmt="hex" data-target="key">Hex</button>
              </span>
              <span class="sf-bytes" id="sk-bytes">0 字节</span>
            </div>
            <textarea class="textarea mono" id="sk-text" rows="2" placeholder="Key：留空 = 空字节串（0 字节）；Hex 允许空格 / 换行分隔，须偶数位 [0-9a-fA-F]"></textarea>
            <span class="err" id="sk-err"></span>
          </div>
          <div class="send-field">
            <div class="send-field-head">
              <span class="sf-label">Value</span>
              <label class="chk"><input type="checkbox" id="sv-null" /> Null（墓碑消息）</label>
              <span class="seg" id="sv-fmt" role="group" aria-label="Value 输入格式">
                <button type="button" class="seg-btn active" data-fmt="string" data-target="value">String</button>
                <button type="button" class="seg-btn" data-fmt="hex" data-target="value">Hex</button>
              </span>
              <span class="sf-bytes" id="sv-bytes">0 字节</span>
            </div>
            <textarea class="textarea mono" id="sv-text" rows="4" placeholder="Value：留空 = 空字节串（0 字节）；勾选 Null 发送 null（墓碑消息，BR-S01 / BR-S02）"></textarea>
            <span class="err" id="sv-err"></span>
          </div>
          <div class="send-headers">
            <div class="send-field-head">
              <span class="sf-label">Headers</span>
              <button type="button" class="btn sm" id="sh-add">${icon('plus')} 添加 Header</button>
              <span class="muted">可增删多组 key/value；值支持 Null / String / Hex</span>
            </div>
            <div id="sh-list" class="header-list"></div>
            <span class="err" id="sh-err"></span>
          </div>
          <div class="send-bytes-summary" id="s-summary"></div>
        </div>

        <div id="send-batch" class="send-panel hidden">
          <div class="batch-controls">
            <label class="field-inline">模式
              <select class="select" id="sb-mode">
                <option value="key_value">Key+Value</option>
                <option value="key_only">仅 Key</option>
                <option value="value_only">仅 Value</option>
              </select>
            </label>
            <label class="field-inline">分隔符 <input class="input mono" id="sb-delim" maxlength="1" style="width:56px;text-align:center" value="," /></label>
            <label class="field-inline">Key 格式 <select class="select" id="sb-kfmt"><option value="string">String</option><option value="hex">Hex</option></select></label>
            <label class="field-inline">Value 格式 <select class="select" id="sb-vfmt"><option value="string">String</option><option value="hex">Hex</option></select></label>
            <span class="dv-spacer"></span>
            <span class="muted" id="sb-lines">共 0 行</span>
          </div>
          <textarea class="textarea mono" id="sb-text" rows="9" placeholder="每行一条，最多 10,000 行；空行忽略。Key+Value 模式按首个分隔符切分（ value 中允许再出现分隔符）。&#10;示例：&#10;order-1008,{&quot;orderId&quot;:1008,&quot;status&quot;:&quot;CREATED&quot;}&#10;order-1009,{&quot;orderId&quot;:1009,&quot;status&quot;:&quot;CREATED&quot;}"></textarea>
          <div class="send-validation" id="sb-validation"></div>
          <span class="err" id="sb-err"></span>
        </div>

        <div id="send-result"></div>
        <div class="send-footnote">可靠性默认值：acks=all · 幂等生产者启用 · 发送超时 30s（可配）· 发送完成后不自动刷新列表 · 关闭对话框即丢弃输入与发送上下文（BR-S05 / BR-S07 / BR-S08）</div>
      </div>`;

    const footerHtml =
      '<button type="button" class="btn" data-cancel>关闭</button>' +
      '<button type="button" class="btn primary" id="send-go">' + icon('send') + ' 发送</button>';

    KM.openModal({
      title: '发送消息 → ' + topic + (fixed ? ' / 分区 ' + opts.partition : ''),
      width: 780,
      bodyHtml,
      footerHtml,
      onMount(root, close, overlay) {
        const $ = (sel) => root.querySelector(sel);
        const skText = $('#sk-text'), svText = $('#sv-text');
        const skNull = $('#sk-null'), svNull = $('#sv-null');
        const shList = $('#sh-list'), sbText = $('#sb-text');

        // ----- single: render helpers -----
        function renderHeadersList() {
          if (!S.single.headers.length) {
            shList.innerHTML = '<div class="muted header-empty">未添加 Header（可选）</div>';
            return;
          }
          shList.innerHTML = S.single.headers.map((h, i) =>
            '<div class="header-row" data-hi="' + i + '">' +
              '<input class="input mono" data-hk="' + i + '" placeholder="Header Key" value="' + esc(h.key) + '" />' +
              '<input class="input mono" data-hv="' + i + '" placeholder="Header Value" value="' + esc(h.valueText) + '"' + (h.null ? ' disabled' : '') + ' />' +
              '<label class="chk"><input type="checkbox" data-hn="' + i + '"' + (h.null ? ' checked' : '') + ' /> Null</label>' +
              '<select class="select sm" data-hf="' + i + '" title="Header 值输入格式"><option value="string"' + (h.format === 'string' ? ' selected' : '') + '>String</option><option value="hex"' + (h.format === 'hex' ? ' selected' : '') + '>Hex</option></select>' +
              '<button type="button" class="icon-btn" data-hdel="' + i + '" title="删除该 Header">' + icon('trash') + '</button>' +
            '</div>'
          ).join('');
        }

        function refreshSingleUi() {
          // byte labels
          const kb = S.single.keyNull ? { label: 'null（0 字节）', bad: false } : byteInfo(S.single.keyFormat, S.single.keyText);
          const vb = S.single.valueNull ? { label: 'null（0 字节）', bad: false } : byteInfo(S.single.valueFormat, S.single.valueText);
          $('#sk-bytes').textContent = kb.label;
          $('#sv-bytes').textContent = vb.label;
          skText.disabled = S.single.keyNull;
          svText.disabled = S.single.valueNull;
          // validation
          const v = A._validateSingle(singleReq());
          S.validation.single = v;
          const errs = { key: '', value: '', header: '' };
          v.errors.forEach((e) => {
            if (e.field === 'key') errs.key = e.message;
            else if (e.field === 'value') errs.value = e.message;
            else if (String(e.field).indexOf('header') === 0 && !errs.header) errs.header = e.message;
          });
          $('#sk-err').textContent = errs.key;
          $('#sv-err').textContent = errs.value;
          $('#sh-err').textContent = errs.header;
          // summary
          $('#s-summary').innerHTML =
            'Key <b>' + esc(kb.label) + '</b> · Value <b>' + esc(vb.label) + '</b> · Headers <b>' + S.single.headers.length + '</b> 项' +
            ' · 目标分区 <b>' + esc(fixed ? '分区 ' + S.partition + '（固定）' : (S.partition === '' ? '自动（分区器）' : '分区 ' + S.partition)) + '</b>';
          updateSendButton();
        }

        function renderValidationBox() {
          const box = $('#sb-validation');
          const v = S.validation.batch;
          if (!v) { box.innerHTML = ''; return; }
          if (v.ok) {
            box.innerHTML = '<span class="ok-text">' + icon('check') + ' 校验结果：' + v.total + ' 行有效，可发送</span>';
          } else {
            const head = '<div class="fail-text">' + icon('warning') + ' 校验未通过（' + v.errors.length + ' 处错误）— 任一行失败将整体不发送并指出行号（BR-S03 / EX-14）</div>';
            const shown = v.errors.slice(0, 5).map((e) => '<li>' + esc(e.message) + '</li>').join('') + (v.errors.length > 5 ? '<li>… 其余 ' + (v.errors.length - 5) + ' 处</li>' : '');
            box.innerHTML = head + '<ul class="err-list">' + shown + '</ul>';
          }
        }
        function updateBatchLines() {
          const raw = String(S.batch.text || '').split(/\r?\n/);
          const nonEmpty = raw.filter((l) => l.trim() !== '').length;
          $('#sb-lines').textContent = '共 ' + raw.length + ' 行（忽略空行后 ' + nonEmpty + ' 行，上限 10,000 行）';
        }
        function validateBatchNow() {
          S.validation.batch = A._validateBatch(batchReq());
          renderValidationBox();
          updateBatchLines();
          updateSendButton();
        }
        const validateBatchDebounced = debounce(validateBatchNow, 150);

        function updateSendButton() {
          const go = $('#send-go');
          if (!go) return;
          let ok = true;
          if (S.mode === 'single') ok = !!(S.validation.single && S.validation.single.ok);
          else ok = !!(S.validation.batch && S.validation.batch.ok);
          go.disabled = S.sending || !ok;
          go.innerHTML = S.sending ? icon('refresh', 'spin') + ' 发送中…' : icon('send') + ' 发送';
        }

        function escErr(e, extra) {
          return '<div class="result-sub mono">' + esc(extra || '') + (e && e.raw ? '原始错误：' + esc(e.raw) : '') + '</div>';
        }

        function resultHtml() {
          if (S.sending) {
            if (S.mode === 'batch') {
              const p = S.progress;
              const pct = p.total ? Math.round((p.done / p.total) * 100) : 0;
              return '<div class="send-progress"><div class="progress"><div class="progress-fill" style="width:' + pct + '%"></div></div><span>发送中 ' + p.done + ' / ' + p.total + '（job://progress）</span></div>';
            }
            return '<div class="send-progress">' + icon('refresh', 'spin') + ' 发送中…（message_send）</div>';
          }
          const R = S.result;
          if (!R) return '';
          if (R.kind === 'single') {
            const res = R.res || {};
            if (res.ok) {
              return '<div class="result-box ok">' + icon('check') +
                ' <b>发送成功</b> · 分区 <b>' + res.partition + '</b> · Offset <span class="mono">' + esc(res.offset) + '</span> · ' + esc(KM.fmtTs(res.timestampMs)) +
                '<div class="result-sub">发送完成后消息列表不会自动刷新（BR-S07）；可回到 Data 页点击「拉取」核对。</div></div>';
            }
            const e = res.error || { message: '发送失败' };
            return '<div class="result-box fail"><div>' +
              '<b>' + icon('warning') + ' 发送失败</b> <span class="code-badge">' + esc(e.code || 'unknown') + '</span>' +
              '<div class="result-msg">' + esc(e.message || '') + '</div>' +
              (e.hint ? '<div class="result-sub">建议：' + esc(e.hint) + '</div>' : '') +
              (e.raw ? '<div class="result-sub mono">原始错误：' + esc(e.raw) + '</div>' : '') +
              '</div>' + (e.retryable ? '<button type="button" class="btn sm" data-retry-single>' + icon('refresh') + ' 重试</button>' : '') + '</div>';
          }
          // batch
          if (R.error) {
            const e = R.error;
            return '<div class="result-box fail"><div><b>' + icon('warning') + ' 批量发送失败</b> <span class="code-badge">' + esc(e.code || 'unknown') + '</span>' +
              '<div class="result-msg">' + esc(e.message || '') + '</div>' + (e.hint ? '<div class="result-sub">建议：' + esc(e.hint) + '</div>' : '') + '</div></div>';
          }
          const res = R.res;
          const retryable = (res.failed || []).some((f) => f.error && f.error.retryable);
          let head;
          if (R.retried) {
            const newly = R.beforeFailed - res.failed.length;
            head = '<div class="result-title">' + icon('refresh') + ' 重试完成：新增成功 <b>' + newly + '</b> 条 · 仍失败 <b>' + res.failed.length + '</b> 条（共 ' + res.total + ' 条）</div>';
          } else {
            head = '<div class="result-title">发送结果：成功 <b class="ok-text">' + res.succeeded + '</b> / 失败 <b class="fail-text">' + res.failed.length + '</b>（共 ' + res.total + ' 条）</div>';
          }
          const rows = (res.failed || []).map((f) =>
            '<tr><td class="mono">第 ' + f.lineNo + ' 行</td><td class="mono">' + esc(f.error.code) + '</td><td>' + esc(f.error.message) + (f.error.hint ? '<div class="muted small">' + esc(f.error.hint) + '</div>' : '') + '</td></tr>'
          ).join('');
          const table = rows ? '<table class="table fail-table"><thead><tr><th style="width:100px">行号</th><th style="width:170px">错误码</th><th>原因</th></tr></thead><tbody>' + rows + '</tbody></table>' : '';
          const btn = retryable ? '<button type="button" class="btn sm" data-retry-batch' + (S.sending ? ' disabled' : '') + '>' + icon('refresh') + ' 重试失败项（仅重发失败行）</button>' : '';
          let note = '';
          if (!res.failed.length) note = '<div class="result-sub">全部发送成功；发送完成后消息列表不会自动刷新（BR-S07）。</div>';
          else if (!retryable && R.retried) note = '<div class="result-sub">剩余失败项为不可重试错误（如 message_too_large），请修正内容后重新发送。</div>';
          return '<div class="result-box ' + (res.failed.length ? 'fail' : 'ok') + '" style="flex-direction:column;align-items:stretch">' + head +
            (res.failed.length ? '<div class="result-sub">失败项：行号 / 错误码 / 原因 · 可点击「重试失败项」仅重发失败行（SEND-06 / EX-15）</div>' + table : '') +
            note + '<div class="result-actions">' + btn + '</div></div>';
        }

        function paintResult() {
          const box = $('#send-result');
          if (box) box.innerHTML = resultHtml();
        }

        function updateModeUi() {
          $('#send-single').classList.toggle('hidden', S.mode !== 'single');
          $('#send-batch').classList.toggle('hidden', S.mode !== 'batch');
          if (S.mode === 'batch') validateBatchNow(); else refreshSingleUi();
          updateSendButton();
        }

        // ----- single events -----
        skText.addEventListener('input', () => { S.single.keyText = skText.value; refreshSingleUi(); });
        svText.addEventListener('input', () => { S.single.valueText = svText.value; refreshSingleUi(); });
        skNull.addEventListener('change', () => { S.single.keyNull = skNull.checked; refreshSingleUi(); });
        svNull.addEventListener('change', () => { S.single.valueNull = svNull.checked; refreshSingleUi(); });
        $('#sk-fmt').addEventListener('click', (e) => {
          const b = e.target.closest('[data-fmt]'); if (!b) return;
          S.single.keyFormat = b.dataset.fmt;
          root.querySelectorAll('#sk-fmt .seg-btn').forEach((x) => x.classList.toggle('active', x === b));
          refreshSingleUi();
        });
        $('#sv-fmt').addEventListener('click', (e) => {
          const b = e.target.closest('[data-fmt]'); if (!b) return;
          S.single.valueFormat = b.dataset.fmt;
          root.querySelectorAll('#sv-fmt .seg-btn').forEach((x) => x.classList.toggle('active', x === b));
          refreshSingleUi();
        });
        $('#sh-add').addEventListener('click', () => {
          S.single.headers.push({ key: '', valueText: '', null: false, format: 'string' });
          renderHeadersList();
          refreshSingleUi();
        });
        shList.addEventListener('input', (e) => {
          const t = e.target;
          const hi = t.dataset.hk != null ? t.dataset.hk : t.dataset.hv;
          if (hi == null) return;
          const h = S.single.headers[Number(hi)]; if (!h) return;
          if (t.dataset.hk != null) h.key = t.value; else h.valueText = t.value;
          refreshSingleUi();
        });
        shList.addEventListener('change', (e) => {
          const t = e.target;
          if (t.dataset.hn != null) {
            const h = S.single.headers[Number(t.dataset.hn)]; if (!h) return;
            h.null = t.checked;
            renderHeadersList();
            refreshSingleUi();
            return;
          }
          if (t.dataset.hf != null) {
            const h = S.single.headers[Number(t.dataset.hf)]; if (!h) return;
            h.format = t.value;
            refreshSingleUi();
          }
        });
        shList.addEventListener('click', (e) => {
          const del = e.target.closest('[data-hdel]');
          if (!del) return;
          S.single.headers.splice(Number(del.dataset.hdel), 1);
          renderHeadersList();
          refreshSingleUi();
        });

        // ----- batch events -----
        sbText.addEventListener('input', () => { S.batch.text = sbText.value; updateBatchLines(); validateBatchDebounced(); });
        $('#sb-mode').addEventListener('change', (e) => { S.batch.mode = e.target.value; validateBatchNow(); });
        $('#sb-delim').addEventListener('input', (e) => { S.batch.delimiter = e.target.value; validateBatchDebounced(); });
        $('#sb-kfmt').addEventListener('change', (e) => { S.batch.keyFormat = e.target.value; validateBatchNow(); });
        $('#sb-vfmt').addEventListener('change', (e) => { S.batch.valueFormat = e.target.value; validateBatchNow(); });

        // ----- mode / partition -----
        root.querySelectorAll('#send-mode input[name="send-mode"]').forEach((r) => {
          r.addEventListener('change', () => { if (r.checked) { S.mode = r.value; updateModeUi(); } });
        });
        $('#send-part').addEventListener('change', (e) => {
          S.partition = e.target.value === '' ? '' : Number(e.target.value);
          refreshSingleUi();
        });

        // ----- send -----
        async function sendSingle() {
          if (S.sending) return;
          const v = A._validateSingle(singleReq());
          S.validation.single = v;
          refreshSingleUi();
          if (!v.ok) { paintResult(); return; }
          S.sending = true; S.result = null;
          updateSendButton(); paintResult();
          let res;
          try {
            res = await A.message_send(singleReq());
          } catch (e) {
            res = { ok: false, error: e || { code: 'unknown', message: '发送失败' } };
          }
          S.sending = false;
          S.result = { kind: 'single', res };
          if (res.ok) KM.markTopicStale(connId, topic);
          updateSendButton(); paintResult();
        }

        async function sendBatch() {
          if (S.sending) return;
          const req = batchReq();
          const v = A._validateBatch(req);
          S.validation.batch = v;
          renderValidationBox(); updateSendButton();
          if (!v.ok) return;
          S.sending = true; S.result = null; S.progress = { done: 0, total: v.total };
          updateSendButton(); paintResult();
          let res;
          try {
            res = await A.message_send_batch(req, {
              onProgress: (done, total) => {
                S.progress = { done, total };
                if (S.sending && S.mode === 'batch') paintResult();
              },
            });
          } catch (e) {
            S.sending = false;
            S.result = { kind: 'batch', res: null, error: e || { code: 'unknown', message: '批量发送失败' } };
            updateSendButton(); paintResult();
            return;
          }
          S.sending = false; S.jobId = res.jobId;
          S.result = { kind: 'batch', res };
          if (res.succeeded > 0) KM.markTopicStale(connId, topic);
          updateSendButton(); paintResult();
        }

        async function retryFailedBatch() {
          if (S.sending || !S.jobId) return;
          const beforeFailed = S.result && S.result.res ? S.result.res.failed.length : 0;
          S.sending = true; updateSendButton(); paintResult();
          try {
            const res = await A.batch_retry({ job_id: S.jobId });
            S.sending = false;
            const newly = beforeFailed - res.failed.length;
            if (newly > 0) KM.markTopicStale(connId, topic);
            S.result = { kind: 'batch', res, retried: true, beforeFailed };
            updateSendButton(); paintResult();
          } catch (e) {
            S.sending = false;
            KM.toast('重试失败：' + (e && e.message ? e.message : e), 'error');
            updateSendButton(); paintResult();
          }
        }

        $('#send-go').addEventListener('click', () => { if (S.mode === 'single') sendSingle(); else sendBatch(); });
        root.addEventListener('click', (e) => {
          if (e.target.closest('[data-retry-single]')) { sendSingle(); return; }
          if (e.target.closest('[data-retry-batch]')) { retryFailedBatch(); return; }
          if (e.target.closest('[data-cancel]')) { close('cancel'); }
        });

        renderHeadersList();
        refreshSingleUi();
        updateModeUi();
        paintResult();
      },
      beforeClose() {
        if (S && S.sending) { KM.toast('发送进行中，请稍候再关闭（EX-24）', 'warn'); return false; }
        return true;
      },
      onClose() {
        if (S.jobId) A.job_close({ job_id: S.jobId });
      },
    });
  }

  // ===========================================================================
  // P-07 创建 Topic 对话框
  // ===========================================================================
  function openCreateTopicDialog(connId) {
    connId = connId || (KM.activeTab() && KM.activeTab().connId) || 'c1';
    const cluster = KM.state.clusters[connId] || {};
    const brokerCount = cluster.brokers ? cluster.brokers.length : (KM.state.connInfo[connId] ? KM.state.connInfo[connId].brokerCount : 3);
    const S = {
      submitting: false,
      configs: [{ key: '', value: '' }],
    };
    const defaultRf = Math.min(3, brokerCount);

    const bodyHtml = `
      <div class="form" id="ct-form">
        <label class="field"><span class="field-label">Topic 名称 <b class="req">*</b></span>
          <input class="input mono" id="ct-name" placeholder="如 orders.events（仅 a-zA-Z0-9._-，长度 1–249）" autocomplete="off" />
          <div class="field-msg" id="ct-name-msg"></div>
        </label>
        <div class="form-grid">
          <label class="field"><span class="field-label">分区数 <b class="req">*</b></span>
            <input class="input" id="ct-parts" type="number" min="1" step="1" value="1" />
            <span class="hint">≥1 的整数（默认 1，BR-T02）</span><span class="err" id="ct-parts-err"></span>
          </label>
          <label class="field"><span class="field-label">副本数 <b class="req">*</b></span>
            <input class="input" id="ct-rf" type="number" min="1" max="${brokerCount}" step="1" value="${defaultRf}" />
            <span class="hint">范围 1–${brokerCount}（可用 Broker 数：${brokerCount}，BR-T02）</span><span class="err" id="ct-rf-err"></span>
          </label>
        </div>
        <div class="section">
          <div class="section-title">配置项（key = value，可选）</div>
          <div class="quick-chips">常用：<button type="button" class="chip-btn" data-qk="retention.ms">retention.ms</button><button type="button" class="chip-btn" data-qk="cleanup.policy">cleanup.policy</button><button type="button" class="chip-btn" data-qk="compression.type">compression.type</button><button type="button" class="chip-btn" data-qk="max.message.bytes">max.message.bytes</button></div>
          <div id="ct-configs"></div>
          <button type="button" class="btn sm" id="ct-add-config">${icon('plus')} 添加配置项</button>
          <div class="field-msg warn" id="ct-dup-msg"></div>
        </div>
        <div class="banner error hidden" id="ct-server-err"></div>
      </div>`;

    const footerHtml =
      '<span class="foot-spacer"></span>' +
      '<button type="button" class="btn" data-cancel>取消</button>' +
      '<button type="button" class="btn primary" id="ct-submit">' + icon('plus') + ' 创建 Topic</button>';

    KM.openModal({
      title: '创建 Topic — ' + KM.connName(connId),
      width: 600,
      bodyHtml,
      footerHtml,
      onMount(root, close) {
        const $ = (sel) => root.querySelector(sel);
        const nameEl = $('#ct-name'), partsEl = $('#ct-parts'), rfEl = $('#ct-rf');

        function configsHtml() {
          return S.configs.map((c, i) =>
            '<div class="config-row" data-ci="' + i + '">' +
              '<input class="input mono" data-ck="' + i + '" placeholder="key，如 retention.ms" value="' + esc(c.key) + '" />' +
              '<span class="eq">=</span>' +
              '<input class="input mono" data-cv="' + i + '" placeholder="value，如 604800000" value="' + esc(c.value) + '" />' +
              '<button type="button" class="icon-btn" data-cdel="' + i + '" title="删除该配置项">' + icon('trash') + '</button>' +
            '</div>'
          ).join('');
        }
        function renderConfigs() { $('#ct-configs').innerHTML = configsHtml(); }

        function dupKeys() {
          const seen = {};
          const dups = [];
          S.configs.forEach((c) => {
            const k = c.key.trim();
            if (!k) return;
            if (seen[k]) { if (dups.indexOf(k) < 0) dups.push(k); } else seen[k] = true;
          });
          return dups;
        }
        function updateConfigMsg() {
          const dups = dupKeys();
          $('#ct-dup-msg').textContent = dups.length ? '配置项「' + dups.join('、') + '」重复，将以后者为准（覆盖，BR-T02）' : '';
        }
        function nameCheck(name) {
          if (!name) return { err: '请输入 Topic 名称', warn: '' };
          if (name.length > 249) return { err: 'Topic 名称过长（' + name.length + ' > 249）', warn: '' };
          if (name === '.' || name === '..') return { err: 'Topic 名称不能为 . 或 ..', warn: '' };
          if (!/^[a-zA-Z0-9._-]+$/.test(name)) return { err: 'Topic 名称含非法字符：仅允许 a-zA-Z0-9._-（BR-T01）', warn: '' };
          const warn = (name.indexOf('.') >= 0 && name.indexOf('_') >= 0) ? '名称同时包含 . 与 _，可能与内部指标命名冲突（BR-T01 警告）' : '';
          return { err: '', warn };
        }
        function updateNameMsg() {
          const n = nameCheck(nameEl.value.trim());
          const el = $('#ct-name-msg');
          if (n.err) { el.className = 'field-msg err'; el.textContent = n.err; }
          else if (n.warn) { el.className = 'field-msg warn'; el.textContent = n.warn; }
          else { el.className = 'field-msg'; el.textContent = ''; }
          nameEl.classList.toggle('invalid', !!n.err && nameEl.value.length > 0);
        }
        function numberCheck() {
          const parts = partsEl.value.trim();
          const rf = rfEl.value.trim();
          let partsErr = '', rfErr = '';
          if (!/^\d+$/.test(parts) || Number(parts) < 1) partsErr = '分区数必须为 ≥1 的整数';
          if (!/^\d+$/.test(rf) || Number(rf) < 1 || Number(rf) > brokerCount) rfErr = '副本数须在 1–' + brokerCount + ' 之间（可用 Broker 数 ' + brokerCount + '）';
          $('#ct-parts-err').textContent = partsErr;
          $('#ct-rf-err').textContent = rfErr;
          partsEl.classList.toggle('invalid', !!partsErr);
          rfEl.classList.toggle('invalid', !!rfErr);
          return { partsErr, rfErr };
        }
        function showServerError(e) {
          const box = $('#ct-server-err');
          box.classList.remove('hidden');
          box.innerHTML = '<div class="banner-main">' + icon('warning') + ' <b>' + esc(e.message || '创建失败') + '</b> <span class="code-badge">' + esc(e.code || 'unknown') + '</span>' +
            (e.hint ? '<div class="banner-sub">建议：' + esc(e.hint) + '</div>' : '') + '</div>';
        }
        function setSubmitting(on) {
          S.submitting = on;
          const btn = $('#ct-submit');
          btn.disabled = on;
          btn.innerHTML = on ? icon('refresh', 'spin') + ' 创建中…' : icon('plus') + ' 创建 Topic';
        }

        async function submit() {
          if (S.submitting) return;
          $('#ct-server-err').classList.add('hidden');
          updateNameMsg();
          const n = nameCheck(nameEl.value.trim());
          const nc = numberCheck();
          if (n.err) { nameEl.focus(); return; }
          if (nc.partsErr) { partsEl.focus(); return; }
          if (nc.rfErr) { rfEl.focus(); return; }
          const req = {
            name: nameEl.value.trim(),
            partitions: Number(partsEl.value),
            replicationFactor: Number(rfEl.value),
            configs: S.configs.filter((c) => c.key.trim()).map((c) => ({ key: c.key.trim(), value: c.value.trim() })),
          };
          setSubmitting(true);
          try {
            const props = await A.topic_create(connId, req);
            setSubmitting(false);
            close('created');
            KM.toast('Topic「' + props.name + '」已创建（' + props.partitionCount + ' 分区 · ' + props.replicationFactor + ' 副本）', 'success');
            try { await KM.ensureTopics(connId, true); } catch (e) { /* ignore */ }
            KM.renderTree();
            KM.renderStatusbar();
            KM.openTab({ connId, kind: 'topic-properties', subject: props.name });
          } catch (e) {
            setSubmitting(false);
            showServerError(e);
            if (e && e.field === 'name') { $('#ct-name-msg').className = 'field-msg err'; $('#ct-name-msg').textContent = e.message; }
            if (e && e.field === 'partitions') $('#ct-parts-err').textContent = e.message;
            if (e && e.field === 'replicationFactor') $('#ct-rf-err').textContent = e.message;
          }
        }

        nameEl.addEventListener('input', () => { updateNameMsg(); $('#ct-server-err').classList.add('hidden'); });
        partsEl.addEventListener('input', () => { numberCheck(); });
        rfEl.addEventListener('input', () => { numberCheck(); });
        root.addEventListener('click', (e) => {
          const qk = e.target.closest('[data-qk]');
          if (qk) {
            S.configs.push({ key: qk.dataset.qk, value: '' });
            renderConfigs(); updateConfigMsg();
            return;
          }
          if (e.target.closest('#ct-add-config')) { S.configs.push({ key: '', value: '' }); renderConfigs(); updateConfigMsg(); return; }
          const del = e.target.closest('[data-cdel]');
          if (del) {
            const i = Number(del.dataset.cdel);
            if (S.configs.length <= 1) { S.configs[0] = { key: '', value: '' }; } else S.configs.splice(i, 1);
            renderConfigs(); updateConfigMsg();
            return;
          }
          if (e.target.closest('#ct-submit')) { submit(); return; }
          if (e.target.closest('[data-cancel]')) close('cancel');
        });
        root.addEventListener('input', (e) => {
          const t = e.target;
          if (t.dataset.ck != null) { S.configs[Number(t.dataset.ck)].key = t.value; updateConfigMsg(); }
          if (t.dataset.cv != null) { S.configs[Number(t.dataset.cv)].value = t.value; }
        });
        root.addEventListener('keydown', (e) => {
          if (e.key === 'Enter' && e.target.tagName === 'INPUT' && e.target.type !== 'number') { e.preventDefault(); submit(); }
        });

        renderConfigs();
        numberCheck();
        updateConfigMsg();
      },
    });
  }

  // ===========================================================================
  // P-08 全局设置对话框
  // ===========================================================================
  function openSettingsDialog() {
    const cur = KM.state.settings;
    const info = KM.state.info || {};
    const fmtOptions = [
      ['yyyy-MM-dd HH:mm:ss.SSS', 'yyyy-MM-dd HH:mm:ss.SSS（本地时间，默认）'],
      ['iso', 'ISO 8601（2026-12-30T06:00:05.120Z）'],
      ['HH:mm:ss.SSS', 'HH:mm:ss.SSS（仅时间）'],
    ];
    const bodyHtml = `
      <div class="form settings-form" id="settings-form">
        <div class="settings-group">
          <div class="section-title">读取</div>
          <div class="form-grid">
            <label class="field"><span class="field-label">默认拉取条数</span>
              <input class="input" id="st-fetch" type="number" min="1" max="1000" value="${cur.defaultFetchCount}" />
              <span class="hint">每分区最多 N 条，范围 1–1000（BR-M01）</span><span class="err" data-serr="defaultFetchCount"></span>
            </label>
            <label class="field"><span class="field-label">单条详情显示上限（MiB）</span>
              <input class="input" id="st-limit" type="number" min="1" max="16" step="1" value="${Math.round(cur.detailRenderLimitBytes / 1048576)}" />
              <span class="hint">范围 1–16 MiB；超过则截断显示并提示，保存原始字节不受限（BR-M09）</span><span class="err" data-serr="detailRenderLimitBytes"></span>
            </label>
          </div>
        </div>
        <div class="settings-group">
          <div class="section-title">显示</div>
          <div class="form-grid">
            <label class="field"><span class="field-label">时间戳格式</span>
              <select class="select" id="st-tsfmt">${fmtOptions.map(([v, lb]) => '<option value="' + v + '"' + (cur.timestampFormat === v ? ' selected' : '') + '>' + lb + '</option>').join('')}</select>
              <span class="err" data-serr="timestampFormat"></span>
            </label>
            <label class="field"><span class="field-label">浏览</span>
              <label class="chk"><input type="checkbox" id="st-internal"${cur.showInternalTopics ? ' checked' : ''} /> 显示内部 Topic（__consumer_offsets 等，BR-B02）</label>
              <span class="hint">与 Topics 列表页开关双向同步；内部 Topic 名称以 __ 开头</span>
            </label>
          </div>
        </div>
        <div class="settings-group">
          <div class="section-title">连接</div>
          <div class="form-grid">
            <label class="field"><span class="field-label">连接超时（秒）</span>
              <input class="input" id="st-ctimeout" type="number" min="1" max="60" value="${Math.round(cur.connectTimeoutMs / 1000)}" />
              <span class="hint">Test 与正式连接共用（BR-C06），默认 10 s</span><span class="err" data-serr="connectTimeoutMs"></span>
            </label>
            <label class="field"><span class="field-label">发送超时（秒）</span>
              <input class="input" id="st-stimeout" type="number" min="1" max="120" value="${Math.round(cur.sendTimeoutMs / 1000)}" />
              <span class="hint">默认 30 s（BR-S05）</span><span class="err" data-serr="sendTimeoutMs"></span>
            </label>
          </div>
        </div>
        <div class="settings-group">
          <div class="section-title">日志</div>
          <div class="form-grid">
            <label class="field"><span class="field-label">日志级别</span>
              <select class="select" id="st-loglevel"><option value="info"${cur.logLevel === 'info' ? ' selected' : ''}>info（默认）</option><option value="debug"${cur.logLevel === 'debug' ? ' selected' : ''}>debug</option></select>
              <span class="hint">本地滚动日志；敏感字段脱敏，不记录消息内容（PLAT-05 / NFR-SEC-01）</span>
            </label>
            <label class="field"><span class="field-label">界面语言</span>
              <select class="select" disabled><option>简体中文（默认）</option><option>English（P2 预留）</option></select>
              <span class="hint">PLAT-02：MVP 仅简体中文；英文为 P2</span>
            </label>
          </div>
        </div>
        <div class="settings-group">
          <div class="section-title">关于</div>
          <div class="about-grid">
            <div><span class="k">版本</span><span class="v mono">${esc(info.version || '-')}（原型）</span></div>
            <div><span class="k">数据目录</span><span class="v mono small">${esc(info.configDir || '-')}</span></div>
            <div><span class="k">日志目录</span><span class="v mono small">${esc(info.logDir || '-')}</span><button type="button" class="link-btn" id="st-openlog">打开日志目录</button></div>
            <div><span class="k">凭据库</span><span class="v">Windows Credential Manager · 可用（原型模拟；不可用时降级为每次连接输入，不落明文，BR-C08）</span></div>
          </div>
        </div>
      </div>`;

    const footerHtml =
      '<button type="button" class="btn ghost" id="st-defaults">恢复默认</button>' +
      '<span class="foot-spacer"></span>' +
      '<button type="button" class="btn" data-cancel>取消</button>' +
      '<button type="button" class="btn primary" id="st-save">' + icon('save') + ' 保存</button>';

    KM.openModal({
      title: '全局设置',
      width: 640,
      bodyHtml,
      footerHtml,
      onMount(root, close) {
        const $ = (sel) => root.querySelector(sel);
        let saving = false;
        function clearErrs() { root.querySelectorAll('[data-serr]').forEach((el) => { el.textContent = ''; }); }
        function setErr(field, msg) { const el = root.querySelector('[data-serr="' + field + '"]'); if (el) el.textContent = msg; }
        function fillDefaults() {
          $('#st-fetch').value = 100; $('#st-limit').value = 1; $('#st-tsfmt').value = 'yyyy-MM-dd HH:mm:ss.SSS';
          $('#st-internal').checked = false; $('#st-ctimeout').value = 10; $('#st-stimeout').value = 30; $('#st-loglevel').value = 'info';
          clearErrs();
        }
        async function save() {
          if (saving) return;
          clearErrs();
          const fetchN = Number($('#st-fetch').value);
          const limitM = Number($('#st-limit').value);
          const cSec = Number($('#st-ctimeout').value);
          const sSec = Number($('#st-stimeout').value);
          let bad = false;
          if (!Number.isInteger(fetchN) || fetchN < 1 || fetchN > 1000) { setErr('defaultFetchCount', '默认拉取条数必须为 1–1000 的整数'); bad = true; }
          if (!Number.isInteger(limitM) || limitM < 1 || limitM > 16) { setErr('detailRenderLimitBytes', '单条详情显示上限须为 1–16 MiB 的整数'); bad = true; }
          if (!Number.isInteger(cSec) || cSec < 1 || cSec > 60) { setErr('connectTimeoutMs', '连接超时须为 1–60 秒'); bad = true; }
          if (!Number.isInteger(sSec) || sSec < 1 || sSec > 120) { setErr('sendTimeoutMs', '发送超时须为 1–120 秒'); bad = true; }
          if (bad) return;
          const patch = {
            defaultFetchCount: fetchN, detailRenderLimitBytes: limitM * 1048576,
            timestampFormat: $('#st-tsfmt').value, showInternalTopics: $('#st-internal').checked,
            connectTimeoutMs: cSec * 1000, sendTimeoutMs: sSec * 1000, logLevel: $('#st-loglevel').value,
          };
          saving = true;
          const btn = $('#st-save'); btn.disabled = true; btn.innerHTML = icon('refresh', 'spin') + ' 保存中…';
          try {
            const res = await A.settings_update(patch);
            KM.state.settings = res;
            saving = false;
            close('saved');
            KM.toast('设置已保存并即时生效（settings.json）', 'success');
            KM.renderTree();
            KM.renderStatusbar();
            KM.renderWorkspace();
          } catch (e) {
            saving = false; btn.disabled = false; btn.innerHTML = icon('save') + ' 保存';
            if (e && e.field) setErr(e.field, e.message);
            KM.toast('保存设置失败：' + (e && e.message ? e.message : e), 'error');
          }
        }
        root.addEventListener('click', (e) => {
          if (e.target.closest('#st-defaults')) { fillDefaults(); return; }
          if (e.target.closest('#st-openlog')) { KM.toast('原型演示：已打开日志目录 ' + (info.logDir || '')); return; }
          if (e.target.closest('#st-save')) { save(); return; }
          if (e.target.closest('[data-cancel]')) close('cancel');
        });
        root.addEventListener('input', (e) => { clearErrs(); });
        root.addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target.tagName === 'INPUT') { e.preventDefault(); save(); } });
      },
    });
  }

  // ===========================================================================
  // 保存单条消息（原始字节，MSG-08）
  // ===========================================================================
  function openSaveMessageDialog(tab, scope) {
    const st = tab.state;
    const index = st.selectedIndex;
    const row = index != null ? st.rows[index] : null;
    const d = st.detail;
    if (!row || !d || d.loading) { KM.toast('请先选中并等待消息渲染完成', 'warn'); return; }
    let field, label, fname;
    if (scope === 'key') {
      field = { kind: 'key' }; label = 'Key';
      fname = tab.subject + '-' + row.partition + '-' + row.offset + '-key.bin';
    } else if (scope === 'value') {
      field = { kind: 'value' }; label = 'Value';
      fname = tab.subject + '-' + row.partition + '-' + row.offset + '-value.bin';
    } else if (scope === 'header') {
      if (d.headerIndex == null) { KM.toast('请先点击选中一个 Header', 'warn'); return; }
      const h = row.headers[d.headerIndex];
      field = { kind: 'header', index: d.headerIndex }; label = 'Header「' + h.key + '」';
      fname = tab.subject + '-' + row.partition + '-' + row.offset + '-header-' + d.headerIndex + '.bin';
    } else return;
    const isNull = scope === 'key' ? row.key.isNull : scope === 'value' ? row.value.isNull : row.headers[d.headerIndex] && row.headers[d.headerIndex].value.isNull;
    if (isNull) { KM.toast(label + ' 为 null，没有可保存的字节', 'warn'); return; }
    const defaultPath = 'C:\\Users\\demo\\Documents\\kafka-monitor\\' + fname;

    const bodyHtml = `
      <div class="form">
        <p class="save-intro">将选中消息（Partition ${row.partition} · Offset <span class="mono">${esc(row.offset)}</span>）的 <b>${esc(label)}</b> 以<b>原始字节</b>写入本地文件：不做任何格式化或编码转换（BR-M08）；保存不受单条显示上限限制，流式写入（BR-M09）。</p>
        <label class="field"><span class="field-label">保存路径</span>
          <input class="input mono" id="sv-path" value="${esc(defaultPath)}" />
          <span class="hint">默认文件名 &lt;topic&gt;-&lt;partition&gt;-&lt;offset&gt;-key|value；可手工修改路径（原型不真正写盘）</span>
        </label>
        <span class="err" id="sv-path-err"></span>
      </div>`;
    const footerHtml = '<span class="foot-spacer"></span><button type="button" class="btn" data-cancel>取消</button><button type="button" class="btn primary" id="sv-do">' + icon('save') + ' 保存</button>';

    KM.openModal({
      title: '保存原始字节 — ' + label,
      width: 560,
      bodyHtml,
      footerHtml,
      onMount(root, close) {
        const pathEl = root.querySelector('#sv-path');
        root.addEventListener('click', async (e) => {
          if (e.target.closest('[data-cancel]')) { close('cancel'); return; }
          const doBtn = e.target.closest('#sv-do');
          if (!doBtn) return;
          const path = pathEl.value.trim();
          const errEl = root.querySelector('#sv-path-err');
          if (!path) { errEl.textContent = '保存路径不能为空'; return; }
          doBtn.disabled = true; doBtn.innerHTML = icon('refresh', 'spin') + ' 保存中…';
          try {
            const res = await A.message_save({ dataset_id: st.datasetId, index, field, path });
            close('saved');
            KM.toast('已保存原始字节 ' + KM.fmtBytes(res.bytesWritten) + '（' + KM.fmtInt(res.bytesWritten) + ' 字节）→ ' + res.path, 'success');
          } catch (err) {
            doBtn.disabled = false; doBtn.innerHTML = icon('save') + ' 保存';
            errEl.textContent = err && err.message ? err.message : '保存失败';
          }
        });
      },
    });
  }

  // ===========================================================================
  // 演示指南（触发词与特殊状态）
  // ===========================================================================
  function openDemoGuide() {
    const bodyHtml = `
      <div class="guide">
        <p class="muted">原型使用本地 Mock 数据，不连接真实 Kafka。以下触发词 / 操作可复现 01 第 8 章（EX-*）中的各类异常与边界态：</p>
        <h3>连接测试（P-02 · Test 状态机）</h3>
        <ul>
          <li>Bootstrap 包含 <code>bad-host</code>（如 <code>bad-host:9092</code>）→ DNS 解析失败（EX-02）。</li>
          <li>Bootstrap 包含 <code>timeout</code>（如 <code>timeout-host:9092</code>）或 <code>10.255.255.1:9092</code> → 连接超时（EX-03）。</li>
          <li>Bootstrap 包含 <code>refused</code> → 连接被拒绝（EX-03）。</li>
          <li>SASL 密码填 <code>wrong</code> → 认证失败（EX-05）。</li>
          <li>TLS 的 CA 路径包含 <code>expired</code> 或 <code>untrusted</code> → TLS 证书错误（EX-04），结果区提供「（慎用）关闭主机名校验并重试」入口。</li>
          <li>Bootstrap 留空 / 格式非法（如 <code>localhost</code> 无端口）→ 字段级校验错误（EX-01 / BR-C01）。</li>
          <li>表单任何字段修改后测试结果回到「尚未测试」（idle）；测试中禁用测试 / 保存（防重复提交）。</li>
          <li>树上「离线演示集群」预置为失败态：✕ 节点 + 错误摘要 + 重试 / 编辑连接；点击「连接」重试仍会超时失败。</li>
        </ul>
        <h3>发送消息（P-05）</h3>
        <ul>
          <li>单条 Value（String）包含 <code>FAIL</code> → 发送失败：<code>authorization_failed</code>（无权限，不可重试）。</li>
          <li>单条 Value 包含 <code>TOOLARGE</code> → <code>message_too_large</code>（超过 Broker 限制，EX-16）。</li>
          <li>批量任意一行包含 <code>FAIL</code> → 该行失败：<code>send_timeout</code>（可重试）；点击「重试失败项」后仅重发失败行并成功（EX-15 / SEND-06）。</li>
          <li>批量某行包含 <code>TOOLARGE</code> → 该行 <code>message_too_large</code>，重试后仍失败。</li>
          <li>Hex 输入 <code>GG</code> 或奇数位（如 <code>ABC</code>）→ 字段级 / 行号级格式错误，阻止发送且不向 Kafka 发任何消息（EX-14 / BR-S02）。</li>
          <li>批量切换为「仅 Key / 仅 Value」、自定义分隔符（如 <code>|</code>）；Key+Value 模式缺少分隔符的行会报错并给出行号（BR-S03）。</li>
          <li>发送成功后回到 Data 页会看到「有新发送的消息」提示 —— 发送后列表不自动刷新（BR-S07），点击「拉取」可见新消息与新的 End Offset。</li>
        </ul>
        <h3>创建 Topic（P-07）</h3>
        <ul>
          <li>名称填已存在的 <code>orders.events</code> → 服务端错误翻译：TOPIC_ALREADY_EXISTS，表单保留（EX-18）。</li>
          <li>名称含 <code>.</code> 与 <code>_</code>（如 <code>a_b.c</code>）→ 就地警告（BR-T01）。</li>
          <li>副本数大于 3 → 就地范围校验；提交后服务端也会返回 INVALID_REPLICATION_FACTOR。</li>
          <li>名称非法字符（如空格 / 中文）→ 就地错误；配置项重复 key → 覆盖警告（BR-T02）。</li>
        </ul>
        <h3>消息拉取 / 边界态（P-04 · P-09）</h3>
        <ul>
          <li>拉取后 0.5s 内点「取消」（或状态栏后台任务「取消」）→ 丢弃本次结果、保留上次结果并提示已取消（BR-M10）。</li>
          <li>分区 0 Data：From Offset = <code>999</code> → 小于 start 自动修正为 1000 并提示；<code>2000</code> → ≥ end 返回空结果与范围提示（EX-09）。</li>
          <li>From Timestamp 选 2027 年 → 该时间之后没有消息；To Timestamp 选 13:00 → 之前没有消息（EX-10）。</li>
          <li>过滤：输入 <code>\\(</code> 等非法正则 → 输入框报错且不应用过滤、列表与命中数保持上次有效结果（EX-13）；字段可多选（Offset / Key / Value / Header Key / Header Value）。</li>
          <li>详情：二进制消息（offset 1005）Text 模式回退 Hex 并说明；JSON / XML 按钮仅在内容合法时可点；大消息（offset 1009）显示截断提示与「保存原始字节」；墓碑消息（offset 1007）显示 null（BR-M04 / BR-M07 / BR-M09）。</li>
        </ul>
        <h3>其他可演示点</h3>
        <ul>
          <li>树上右键连接 / 文件夹 / Topic / Partition / Group 可打开上下文菜单（连接、断开、刷新、编辑、删除、发送消息、创建 Topic）。</li>
          <li>消费组：g-order-consumer（已过期 + 异常 + 无提交）、g-report-old（空组有提交）、g-rebalance-demo（PreparingRebalance 提示，EX-20）、g-new-empty（无提交位点空态）。</li>
          <li>设置中调大单条详情显示上限到 2 MiB 后，offset 1009 的大消息不再截断；切换时间戳格式立即作用于列表 / 详情。</li>
          <li>Topic → Properties → 内容类型改为 Hex / JSON 并保存后回到 Data 页，列表预览与详情默认格式随之变化（TOPIC-05）。</li>
        </ul>
      </div>`;
    KM.openModal({
      title: '演示指南 — 触发词与特殊状态',
      width: 720,
      bodyHtml,
      footerHtml: '<span class="foot-spacer"></span><button type="button" class="btn primary" data-cancel>知道了</button>',
      onMount(root, close) {
        root.addEventListener('click', (e) => { if (e.target.closest('[data-cancel]')) close('ok'); });
      },
    });
  }

  KM.openConnectionDialog = openConnectionDialog;
  KM.openSendDialog = openSendDialog;
  KM.openCreateTopicDialog = openCreateTopicDialog;
  KM.openSettingsDialog = openSettingsDialog;
  KM.openSaveMessageDialog = openSaveMessageDialog;
  KM.openDemoGuide = openDemoGuide;
})();
