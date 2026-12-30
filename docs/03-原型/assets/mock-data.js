/*
 * Kafka Monitor 交互原型 · Mock 数据层（框架无关先行版）
 * 数据形状对齐 02 §7.4 DTO（ConnectionDetail / TopicSummary / PartitionInfo / TopicProperties /
 * PartitionInfo / GroupSummary / GroupDetail / Settings），便于后续替换为真实 IPC 调用。
 *
 * 内部记录（Record）保存原始字节：key/value 为 Uint8Array | null，headers 为有序 {key, value}。
 * 仅用于浏览器端 Mock 后端（mock-api.js），不直接暴露给 UI。
 */
(function () {
  'use strict';

  const enc = (s) => new TextEncoder().encode(s);
  const hexBytes = (h) => {
    const c = h.replace(/\s+/g, '');
    const out = new Uint8Array(c.length / 2);
    for (let i = 0; i < out.length; i++) out[i] = parseInt(c.substr(i * 2, 2), 16);
    return out;
  };
  // 固定到 2026-12-30 本地时间，保证原型里时间戳展示稳定可读
  const L = (h, m, s, ms) => new Date(2026, 11, 30, h, m, s, ms || 0).getTime();
  const ISO = '2026-12-30T15:00:00+08:00';

  function toBytes(v) {
    if (v === null || v === undefined) return null;
    if (typeof v === 'string') return enc(v);
    if (v.hex !== undefined) return hexBytes(v.hex);
    if (v.bytes !== undefined) return v.bytes;
    throw new Error('mock-data: unsupported field spec');
  }

  function mkRec(partition, offset, ts, key, value, headers, extra) {
    const rec = {
      partition,
      offset,
      timestampMs: ts,
      timestampType: 'create',
      key: toBytes(key),
      value: toBytes(value),
      headers: (headers || []).map(([k, v]) => ({ key: k, value: toBytes(v) })),
    };
    if (extra) Object.assign(rec, extra);
    return rec;
  }

  function defaultConfigs() {
    return [
      { name: 'cleanup.policy', value: 'delete', readOnly: true, isDefault: true },
      { name: 'compression.type', value: 'producer', readOnly: true, isDefault: true },
      { name: 'max.message.bytes', value: '1048576', readOnly: true, isDefault: true },
      { name: 'min.insync.replicas', value: '1', readOnly: true, isDefault: true },
      { name: 'retention.bytes', value: '-1', readOnly: true, isDefault: true },
      { name: 'retention.ms', value: '604800000', readOnly: true, isDefault: true },
      { name: 'segment.bytes', value: '1073741824', readOnly: true, isDefault: true },
    ];
  }

  function topicConfigs(overrides) {
    const list = defaultConfigs();
    Object.keys(overrides || {}).forEach((name) => {
      const v = String(overrides[name]);
      const hit = list.find((c) => c.name === name);
      if (hit) {
        hit.value = v;
        hit.isDefault = false;
      } else {
        list.push({ name, value: v, readOnly: true, isDefault: false });
      }
    });
    return list.sort((a, b) => a.name.localeCompare(b.name));
  }

  /**
   * 根据 spec 构造 Topic 的内部数据结构：
   *  summary(TopicSummary) / partitions(PartitionInfo[]) / properties(TopicProperties) /
   *  prefs(TopicPrefs) / records(每个分区的内部记录数组)
   */
  function buildTopic(spec) {
    const brokerCount = spec.brokerCount || 3;
    const records = [];
    const partitions = [];
    for (let p = 0; p < spec.partitionCount; p++) {
      const recs = (spec.records && spec.records[p]) || [];
      recs.sort((a, b) => a.offset - b.offset);
      records.push(recs);
      const logStart = recs.length ? recs[0].offset : (spec.emptyStarts ? spec.emptyStarts[p] : 0);
      const logEnd = recs.length ? recs[recs.length - 1].offset + 1 : logStart;
      const leader = spec.leaders ? spec.leaders[p] : p % brokerCount;
      const replicas = spec.replicas
        ? spec.replicas[p]
        : Array.from({ length: spec.replicationFactor }, (_, i) => (leader === null ? i : (leader + i) % brokerCount));
      const isr = spec.isr ? spec.isr[p] : (leader === null ? replicas.slice(1) : replicas.slice());
      let sizeBytes = null;
      if (recs.length && !(spec.sizeNull || []).includes(p)) {
        let bytes = 0;
        recs.forEach((r) => {
          bytes += (r.key ? r.key.length : 0) + (r.sizeOverrideBytes != null ? r.sizeOverrideBytes : (r.value ? r.value.length : 0));
          r.headers.forEach((h) => { bytes += h.key.length + (h.value ? h.value.length : 0); });
        });
        sizeBytes = Math.round(bytes * 1.35 + 8192);
      }
      partitions.push({
        partition: p,
        leader,
        replicas,
        isr,
        logStart: String(logStart),
        logEnd: String(logEnd),
        sizeBytes,
      });
    }
    const internal = spec.name.startsWith('__');
    const configs = spec.configs || topicConfigs();
    return {
      summary: { name: spec.name, partitionCount: spec.partitionCount, replicationFactor: spec.replicationFactor, internal },
      partitions,
      properties: {
        name: spec.name,
        internal,
        partitionCount: spec.partitionCount,
        replicationFactor: spec.replicationFactor,
        configs,
      },
      prefs: {
        keyContentType: spec.keyContentType || 'auto',
        valueContentType: spec.valueContentType || 'auto',
      },
      records,
      rrCounter: 0,
    };
  }

  function makeGroup(groupId, state, protocolType, members, offsets, notices) {
    return { groupId, state, protocolType, members, offsets, notices: notices || [] };
  }

  function bigOrderPayload() {
    const items = [];
    for (let i = 0; i < 48; i++) {
      items.push({ sku: 'SKU-' + String(1000 + i), qty: (i % 7) + 1, price: Number((9.9 + i * 1.37).toFixed(2)) });
    }
    return JSON.stringify({
      orderId: 1007,
      status: 'CREATED',
      currency: 'CNY',
      note: '大消息示例（模拟 1.32 MiB，用于演示 BR-M09 / EX-11 截断与保存原始字节）',
      items,
    });
  }

  // ---------------------------------------------------------------------------
  // Cluster A：本地开发集群（完整演示数据：orders.events 手工构造 + 其余主题程序生成）
  // ---------------------------------------------------------------------------
  function clusterA() {
    const orders = buildTopic({
      name: 'orders.events',
      partitionCount: 3,
      replicationFactor: 3,
      brokerCount: 3,
      leaders: [0, 1, 2],
      sizeNull: [2],
      configs: topicConfigs({ 'retention.ms': '86400000', 'min.insync.replicas': '2' }),
      records: [
        [
          mkRec(0, 1000, L(14, 0, 5, 120), 'order-1001',
            JSON.stringify({ orderId: 1001, status: 'CREATED', amount: 129.5, currency: 'CNY', items: [{ sku: 'A-1', qty: 2 }], customer: { id: 'u-88', tier: 'gold' } }),
            [['trace-id', 't-9f2a41'], ['content-type', 'application/json']]),
          mkRec(0, 1001, L(14, 5, 12, 480), 'order-1001',
            JSON.stringify({ orderId: 1001, status: 'PAID', amount: 129.5, paidAt: '2026-12-30T14:05:12+08:00', channel: 'ALIPAY' }),
            [['trace-id', 't-9f2a41'], ['content-type', 'application/json']]),
          mkRec(0, 1002, L(14, 10, 33, 900), 'order-1002',
            '<order><id>1002</id><status>CREATED</status><amount>88.00</amount><items><item><sku>B-2</sku><qty>1</qty></item><item><sku>C-9</sku><qty>2</qty></item></items></order>',
            [['content-type', 'application/xml']]),
          mkRec(0, 1003, L(14, 15, 1, 250), 'order-1003',
            JSON.stringify({ orderId: 1003, status: 'CREATED', amount: 2560.0, items: [{ sku: 'C-9', qty: 4 }, { sku: 'A-1', qty: 1 }] }),
            [['trace-id', 't-77bd02'], ['content-type', 'application/json']]),
          mkRec(0, 1004, L(14, 20, 44, 610), 'order-1002',
            'order-1002 status changed: CREATED -> SHIPPED',
            [['source', 'fulfillment-svc']]),
          mkRec(0, 1005, L(14, 26, 10, 50), 'order-1004',
            { hex: '00 01 04 FF FE 10 20 7F 80 81 9A A5 C0 DE AD BE EF 00 00 00 01 02 03 04 05' },
            [['content-type', 'application/octet-stream'], ['encoding', 'binary']]),
          mkRec(0, 1006, L(14, 31, 27, 730), 'order-1005',
            JSON.stringify({ orderId: 1005, status: 'CANCELLED', reason: '库存不足', refund: true }),
            [['trace-id', 't-9f2a41'], ['content-type', 'application/json']]),
          mkRec(0, 1007, L(14, 36, 2, 140), 'order-1001', null, []),
          mkRec(0, 1008, L(14, 42, 18, 300), 'order-1006',
            JSON.stringify({ orderId: 1006, status: 'CREATED', amount: 45.0, items: [{ sku: 'D-3', qty: 1 }] }),
            [['trace-id', 't-4c11e8'], ['content-type', 'application/json']]),
          mkRec(0, 1009, L(14, 48, 55, 910), 'order-1007', bigOrderPayload(),
            [['content-type', 'application/json'], ['trace-id', 't-5a0d77']], { sizeOverrideBytes: 1384120 }),
        ],
        [
          mkRec(1, 2040, L(14, 2, 11, 20), 'order-2001',
            JSON.stringify({ orderId: 2001, status: 'CREATED', amount: 66.0, items: [{ sku: 'E-1', qty: 3 }] }),
            [['trace-id', 't-1a02c9']]),
          mkRec(1, 2041, L(14, 12, 45, 380), 'order-2002',
            JSON.stringify({ orderId: 2002, status: 'CREATED', amount: 310.5, items: [{ sku: 'B-2', qty: 2 }] }),
            [['trace-id', 't-1a02c9'], ['content-type', 'application/json']]),
          mkRec(1, 2042, L(14, 18, 9, 700), 'order-2002',
            'order-2002 status changed: CREATED -> PAID', [['source', 'fulfillment-svc']]),
          mkRec(1, 2043, L(14, 33, 52, 210), 'order-2003',
            JSON.stringify({ orderId: 2003, status: 'CREATED', amount: 18.8, items: [{ sku: 'D-3', qty: 2 }] }),
            [['trace-id', 't-63aa10']]),
          mkRec(1, 2044, L(14, 40, 16, 560), 'order-2004',
            JSON.stringify({ orderId: 2004, status: 'PAID', amount: 899.0, channel: 'WECHAT' }),
            [['trace-id', 't-63aa10'], ['content-type', 'application/json']]),
          mkRec(1, 2045, L(14, 45, 30, 880), null,
            'system broadcast: maintenance window at 16:00', [['source', 'ops-center']]),
          mkRec(1, 2046, L(14, 50, 20, 40), 'order-2005',
            JSON.stringify({ orderId: 2005, status: 'CREATED', amount: 75.0, items: [{ sku: 'A-1', qty: 1 }] }),
            [['trace-id', 't-63aa10']]),
        ],
        [
          mkRec(2, 3100, L(14, 3, 30, 400), 'order-3001',
            JSON.stringify({ orderId: 3001, status: 'CREATED', amount: 120.0, items: [{ sku: 'F-4', qty: 1 }] }), []),
          mkRec(2, 3101, L(14, 16, 22, 150), 'order-3002',
            JSON.stringify({ orderId: 3002, status: 'CREATED', amount: 640.0, items: [{ sku: 'C-9', qty: 1 }] }),
            [['trace-id', 't-8802f1']]),
          mkRec(2, 3102, L(14, 27, 44, 520), 'order-3002',
            '<order><id>3002</id><status>PAID</status><amount>640.00</amount><channel>ALIPAY</channel></order>',
            [['content-type', 'application/xml']]),
          mkRec(2, 3103, L(14, 35, 10, 870), 'order-3003',
            JSON.stringify({ orderId: 3003, status: 'CREATED', amount: 52.0, items: [{ sku: 'B-2', qty: 1 }] }),
            [['trace-id', 't-8802f1'], ['content-type', 'application/json'], ['x-retry', '2']]),
          mkRec(2, 3104, L(14, 41, 39, 230), 'order-3004',
            JSON.stringify({ orderId: 3004, status: 'PAID', amount: 1499.0, channel: 'ALIPAY' }),
            [['trace-id', 't-8802f1']]),
          mkRec(2, 3105, L(14, 47, 12, 660), 'order-3005',
            JSON.stringify({ orderId: 3005, status: 'SHIPPED', carrier: 'SF', trackingNo: 'SF1234567890' }), []),
          mkRec(2, 3106, L(14, 52, 5, 330), 'order-3006',
            JSON.stringify({ orderId: 3006, status: 'CREATED', amount: 230.0, items: [{ sku: 'E-1', qty: 2 }] }), []),
        ],
      ],
    });

    // payments.transactions：offset 步长为 2（模拟 offset 空洞），3 分区 × 5 条
    const payRecords = [];
    const methods = ['ALIPAY', 'WECHAT', 'UNIONPAY', 'BALANCE'];
    for (let p = 0; p < 3; p++) {
      const arr = [];
      const base = 100 + p * 200;
      for (let i = 0; i < 5; i++) {
        const orderId = 1001 + i + p * 10;
        arr.push(mkRec(p, base + i * 2, L(14, 2 + i * 9, (i * 13) % 60, 111),
          'order-' + orderId,
          JSON.stringify({ txId: 'tx-' + p + '-' + i, orderId, amount: Number((32.5 + i * 17.25 + p * 8).toFixed(2)), method: methods[(i + p) % 4], status: i === 4 ? 'REFUNDED' : 'SUCCESS' }),
          [['content-type', 'application/json'], ['trace-id', 't-pay-' + p + i]]));
      }
      payRecords.push(arr);
    }
    const payments = buildTopic({
      name: 'payments.transactions', partitionCount: 3, replicationFactor: 3, brokerCount: 3,
      leaders: [1, 2, 0], records: payRecords,
      configs: topicConfigs({ 'cleanup.policy': 'compact,delete' }),
    });

    // user.activity：2 分区 × 5 条
    const actRecords = [];
    const actions = ['view_product', 'add_cart', 'checkout', 'search', 'view_order'];
    for (let p = 0; p < 2; p++) {
      const arr = [];
      const base = 2500 + p * 100;
      for (let i = 0; i < 5; i++) {
        arr.push(mkRec(p, base + i, L(13, 50 + i * 3 + p, (i * 17) % 60, 222),
          'u-' + (80 + i),
          JSON.stringify({ userId: 'u-' + (80 + i), action: actions[(i + p) % 5], sku: 'A-' + (i + 1), sessionId: 's-' + (1000 + p * 10 + i) }),
          [['content-type', 'application/json']]));
      }
      actRecords.push(arr);
    }
    const activity = buildTopic({
      name: 'user.activity', partitionCount: 2, replicationFactor: 2, brokerCount: 3,
      leaders: [0, 1], records: actRecords,
      sizeNull: [1],
    });

    // app.logs：1 分区文本日志
    const logLines = [
      'INFO  [http-nio-8080-exec-3] c.e.kafka.OrderController - GET /api/orders/1001 -> 200 (12 ms)',
      'INFO  [http-nio-8080-exec-5] c.e.kafka.OrderController - POST /api/orders -> 201 (48 ms)',
      'WARN  [kafka-producer-network-thread] o.a.k.c.p.internals.Sender - Expiring 1 record(s) for orders.events-1:120000 ms',
      'INFO  [http-nio-8080-exec-2] c.e.kafka.PaymentConsumer - committed offset orders.events-0 -> 1007',
      'ERROR [http-nio-8080-exec-7] c.e.kafka.OrderController - Failed to parse payload: unexpected token at position 12',
      'INFO  [http-nio-8080-exec-4] c.e.kafka.OrderController - GET /api/orders/1002 -> 200 (9 ms)',
      'INFO  [scheduling-1] c.e.kafka.ReportJob - hourly report finished in 1840 ms',
      'DEBUG [http-nio-8080-exec-1] c.e.kafka.OrderController - request headers: trace-id=t-4c11e8',
    ];
    const logRecords = [logLines.map((line, i) => mkRec(0, 5000 + i, L(14, 1 + i * 7, (i * 19) % 60, 333), null, line, []))];
    const appLogs = buildTopic({
      name: 'app.logs', partitionCount: 1, replicationFactor: 1, brokerCount: 3,
      leaders: [0], records: logRecords,
    });

    // notifications：2 分区 × 4 条
    const notifRecords = [];
    const channels = ['SMS', 'EMAIL', 'PUSH', 'SMS'];
    for (let p = 0; p < 2; p++) {
      const arr = [];
      for (let i = 0; i < 4; i++) {
        const id = 7000 + p * 10 + i;
        arr.push(mkRec(p, p * 10 + i, L(14, 5 + i * 11 + p * 2, (i * 23) % 60, 444),
          'u-' + (80 + i),
          JSON.stringify({ notifyId: 'n-' + id, channel: channels[i], to: 'u-' + (80 + i), template: i % 2 ? 'ORDER_PAID' : 'ORDER_SHIPPED' }),
          [['content-type', 'application/json']]));
      }
      notifRecords.push(arr);
    }
    const notifications = buildTopic({
      name: 'notifications', partitionCount: 2, replicationFactor: 2, brokerCount: 3,
      leaders: [2, 0], records: notifRecords,
    });

    // dead-letter：含二进制与损坏 JSON 的 DLQ 示例
    const dlq = buildTopic({
      name: 'dead-letter', partitionCount: 1, replicationFactor: 1, brokerCount: 3,
      leaders: [0],
      records: [[
        mkRec(0, 0, L(14, 24, 5, 100), 'order-1003',
          JSON.stringify({ originalTopic: 'orders.events', error: 'DeserializationException', payload: '{broken json' }),
          [['dlq-reason', 'deserialization'], ['original-topic', 'orders.events']]),
        mkRec(0, 1, L(14, 29, 40, 500), 'order-1005',
          { hex: 'DE AD BE EF 00 FF 10 20 41 42 43 7F 80' },
          [['dlq-reason', 'binary-payload'], ['original-topic', 'orders.events']]),
        mkRec(0, 2, L(14, 38, 12, 900), 'order-1009',
          JSON.stringify({ originalTopic: 'orders.events', error: 'RecordTooLargeException', payloadLength: 1384120 }),
          [['dlq-reason', 'too-large']]),
      ]],
    });

    // inventory.updates：3 分区 × 3 条
    const invRecords = [];
    for (let p = 0; p < 3; p++) {
      const arr = [];
      for (let i = 0; i < 3; i++) {
        arr.push(mkRec(p, 700 + p * 1000 + i, L(14, 4 + i * 15 + p, (i * 29) % 60, 555),
          'sku-' + String.fromCharCode(65 + ((i + p) % 5)) + '-' + (i + 1),
          JSON.stringify({ sku: String.fromCharCode(65 + ((i + p) % 5)) + '-' + (i + 1), delta: (i % 2 ? -2 : 5) + p, warehouse: 'WH-SH-0' + (p + 1), operator: 'wms-sync' }),
          [['content-type', 'application/json']]));
      }
      invRecords.push(arr);
    }
    const inventory = buildTopic({
      name: 'inventory.updates', partitionCount: 3, replicationFactor: 3, brokerCount: 3,
      leaders: [1, 0, 2], records: invRecords,
    });

    // test.binary：纯二进制消息（自动 → Hex）
    const testBinary = buildTopic({
      name: 'test.binary', partitionCount: 1, replicationFactor: 1, brokerCount: 3,
      leaders: [0],
      records: [[
        mkRec(0, 9000, L(14, 7, 7, 700), null, { hex: 'FF D8 FF E0 00 10 4A 46 49 46 00 01' }, []),
        mkRec(0, 9001, L(14, 14, 14, 140), { hex: '00 01 02 03' }, { hex: '89 50 4E 47 0D 0A 1A 0A 00 00 00 0D' }, [['content-type', 'image/png']]),
        mkRec(0, 9002, L(14, 21, 21, 210), 'bin-key', { hex: 'DE AD BE EF 01 02 03 04 05 06 07 08' }, []),
        mkRec(0, 9003, L(14, 28, 28, 280), null, { hex: 'C3 28 A0 A1 FF FE 80 81 9F' }, [['note', 'invalid utf-8']]),
      ]],
    });

    // 内部 Topic（默认隐藏，打开"显示内部 Topic"可见）
    const offsetsTopic = buildTopic({
      name: '__consumer_offsets', partitionCount: 50, replicationFactor: 3, brokerCount: 3,
      emptyStarts: Array.from({ length: 50 }, (_, i) => 12000 + i * 37),
    });
    const txnTopic = buildTopic({
      name: '__transaction_state', partitionCount: 50, replicationFactor: 3, brokerCount: 3,
    });

    const topics = [orders, payments, activity, appLogs, notifications, dlq, inventory, testBinary, offsetsTopic, txnTopic];

    const groups = [
      makeGroup('g-order-consumer', 'Stable', 'consumer', [
        { memberId: 'consumer-g-order-consumer-1-6f0c2d9e', clientId: 'order-service-1', host: '/10.0.3.21',
          assignments: [{ topic: 'orders.events', partitions: [0, 1] }, { topic: 'payments.transactions', partitions: [0, 1] }] },
        { memberId: 'consumer-g-order-consumer-2-1b7a4c0f', clientId: 'order-service-2', host: '/10.0.3.22',
          assignments: [{ topic: 'orders.events', partitions: [2] }, { topic: 'payments.transactions', partitions: [2] }] },
      ], [
        { topic: 'orders.events', partition: 0, committed: 1007 },
        { topic: 'orders.events', partition: 1, committed: 2041 },
        { topic: 'orders.events', partition: 2, committed: 3090 },   // < logStart 3100 → 已过期
        { topic: 'payments.transactions', partition: 0, committed: 106 },
        { topic: 'payments.transactions', partition: 1, committed: null },  // 无提交
        { topic: 'payments.transactions', partition: 2, committed: 999 },   // > logEnd → 异常
      ]),
      makeGroup('g-payment-analytics', 'Stable', 'consumer', [
        { memberId: 'consumer-g-payment-analytics-1-aa912c37', clientId: 'payment-analytics-1', host: '/10.0.3.31',
          assignments: [{ topic: 'payments.transactions', partitions: [0, 1, 2] }] },
      ], [
        { topic: 'orders.events', partition: 0, committed: null },
        { topic: 'payments.transactions', partition: 0, committed: 108 },
        { topic: 'payments.transactions', partition: 1, committed: 308 },
        { topic: 'payments.transactions', partition: 2, committed: 508 },
      ]),
      makeGroup('g-report-old', 'Empty', 'consumer', [], [
        { topic: 'app.logs', partition: 0, committed: 5003 },
        { topic: 'user.activity', partition: 0, committed: 1 },        // < logStart 2500 → 已过期
        { topic: 'user.activity', partition: 1, committed: null },
      ]),
      makeGroup('g-rebalance-demo', 'PreparingRebalance', 'consumer', [
        { memberId: 'consumer-g-rebalance-demo-1-77e5b1a2', clientId: 'rebalance-demo-1', host: '/10.0.3.41',
          assignments: [{ topic: 'notifications', partitions: [0, 1] }] },
      ], [
        { topic: 'notifications', partition: 0, committed: 2 },
        { topic: 'notifications', partition: 1, committed: null },
      ], [
        { code: 'PREPARING_REBALANCE', message: '消费组正在重平衡（PreparingRebalance），数据可能不完整，建议稍后刷新（EX-20）' },
      ]),
      makeGroup('g-new-empty', 'Empty', 'consumer', [], []),
    ];

    return {
      brokers: [
        { id: 0, host: 'localhost', port: 9092, rack: 'rack-a' },
        { id: 1, host: 'localhost', port: 9093, rack: 'rack-b' },
        { id: 2, host: 'localhost', port: 9094, rack: null },
      ],
      topics,
      groups,
      clusterId: 'kafka-monitor-demo-cluster',
    };
  }

  // ---------------------------------------------------------------------------
  // Cluster B：预发集群（较小的数据集，演示多连接）
  // ---------------------------------------------------------------------------
  function clusterB() {
    const orderRecs = [];
    for (let p = 0; p < 3; p++) {
      const arr = [];
      for (let i = 0; i < 3; i++) {
        arr.push(mkRec(p, 300 + p * 100 + i, L(15, 5 + i * 8 + p, 10, 100),
          'stg-order-' + (500 + i),
          JSON.stringify({ orderId: 500 + i, env: 'staging', status: i === 2 ? 'PAID' : 'CREATED' }),
          [['content-type', 'application/json']]));
      }
      orderRecs.push(arr);
    }
    const stagingOrders = buildTopic({
      name: 'staging.orders', partitionCount: 3, replicationFactor: 3, brokerCount: 3, leaders: [0, 1, 2], records: orderRecs,
    });
    const payRecs = [];
    for (let p = 0; p < 2; p++) {
      payRecs.push([
        mkRec(p, 10 + p * 50, L(15, 12 + p * 9, 30, 222), 'stg-order-500',
          JSON.stringify({ txId: 'stg-tx-' + p, status: 'SUCCESS' }), [['content-type', 'application/json']]),
        mkRec(p, 11 + p * 50, L(15, 18 + p * 9, 45, 333), 'stg-order-501',
          JSON.stringify({ txId: 'stg-tx-' + (p + 2), status: 'SUCCESS' }), [['content-type', 'application/json']]),
      ]);
    }
    const stagingPay = buildTopic({
      name: 'staging.payments', partitionCount: 2, replicationFactor: 2, brokerCount: 3, leaders: [1, 2], records: payRecs,
    });
    const stagingAudit = buildTopic({
      name: 'staging.audit', partitionCount: 1, replicationFactor: 1, brokerCount: 3, leaders: [0],
      records: [[
        mkRec(0, 0, L(15, 20, 1, 1), null, 'audit: staging deploy 2.14.0 by ci-bot', []),
        mkRec(0, 1, L(15, 21, 2, 2), null, 'audit: feature flag checkout_v2 enabled', []),
      ]],
    });
    const stagingOffsets = buildTopic({
      name: '__consumer_offsets', partitionCount: 50, replicationFactor: 3, brokerCount: 3,
    });

    const groups = [
      makeGroup('staging-order-consumer', 'Stable', 'consumer', [
        { memberId: 'consumer-staging-order-consumer-1-3c9d', clientId: 'staging-order-svc', host: '/10.20.1.11',
          assignments: [{ topic: 'staging.orders', partitions: [0, 1, 2] }] },
      ], [
        { topic: 'staging.orders', partition: 0, committed: 301 },
        { topic: 'staging.orders', partition: 1, committed: null },
        { topic: 'staging.orders', partition: 2, committed: 302 },
      ]),
      makeGroup('staging-cleanup', 'Empty', 'consumer', [], [
        { topic: 'staging.audit', partition: 0, committed: 1 },
      ]),
    ];

    return {
      brokers: [
        { id: 0, host: 'kafka-pre-1.internal', port: 9093, rack: 'az-1' },
        { id: 1, host: 'kafka-pre-2.internal', port: 9093, rack: 'az-2' },
        { id: 2, host: 'kafka-pre-3.internal', port: 9093, rack: null },
      ],
      topics: [stagingOrders, stagingPay, stagingAudit, stagingOffsets],
      groups,
      clusterId: 'kafka-monitor-staging',
    };
  }

  function initialDb() {
    const connections = [
      {
        id: 'c1', name: '本地开发集群', bootstrapServers: 'localhost:9092', securityProtocol: 'PLAINTEXT',
        note: '本机 Kafka 3.7（KRaft），用于演示完整 P0 路径',
        createdAt: ISO, updatedAt: ISO,
      },
      {
        id: 'c2', name: '预发集群', bootstrapServers: 'kafka-pre.staging.internal:9093', securityProtocol: 'SASL_SSL',
        sasl: { mechanism: 'SCRAM-SHA-512', username: 'svc-kafka-monitor' },
        tls: { caPath: 'C:\\certs\\staging-ca.pem', clientCertPath: '', clientKeyPath: '', verifyHostname: true },
        note: '预发环境 · SASL_SSL + SCRAM-SHA-512', createdAt: ISO, updatedAt: ISO,
      },
      {
        id: 'c3', name: '离线演示集群', bootstrapServers: '10.255.255.1:9092', securityProtocol: 'PLAINTEXT',
        note: '演示连接失败（超时）与失败节点态（P-09 / EX-03）', createdAt: ISO, updatedAt: ISO,
      },
    ];
    return {
      connections,
      secrets: { c1: {}, c2: { saslPassword: 'staging-demo-secret' }, c3: {} },
      clusters: { c1: clusterA(), c2: clusterB() },
      settings: {
        defaultFetchCount: 100,
        detailRenderLimitBytes: 1048576,
        timestampFormat: 'yyyy-MM-dd HH:mm:ss.SSS',
        connectTimeoutMs: 10000,
        sendTimeoutMs: 30000,
        showInternalTopics: false,
        language: 'zh-CN',
        logLevel: 'info',
      },
      appInfo: {
        version: '0.1.0-prototype',
        os: 'Windows 11 (WebView 原型)',
        configDir: 'C:\\Users\\demo\\AppData\\Roaming\\Kafka Monitor',
        logDir: 'C:\\Users\\demo\\AppData\\Roaming\\Kafka Monitor\\logs',
      },
    };
  }

  window.KmMockData = {
    initialDb,
    createCluster: clusterA,
    defaultConfigs,
    topicConfigs,
    hexBytes,
  };
})();
