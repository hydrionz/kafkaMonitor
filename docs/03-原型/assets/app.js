/*
 * Kafka Monitor 交互原型 · 启动入口
 * 加载设置 / 连接列表 → 渲染外壳（P-01）→ 处理深链路由（#/…）→ 监听 hashchange。
 */
(function () {
  'use strict';

  async function start() {
    try {
      await window.KM.boot();
    } catch (e) {
      const ws = document.getElementById('workspace');
      if (ws) {
        ws.innerHTML = '<div class="ws-empty"><h2>原型初始化失败</h2><p class="mono">' + window.KM.esc(e && e.message ? e.message : e) + '</p></div>';
      }
      return;
    }
    await window.KM.handleRoute();
    window.addEventListener('hashchange', () => { window.KM.handleRoute(); });
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
})();
