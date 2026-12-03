// 本机 HTTP 服务：既接收 device-feed 的 {stream,record} 来件（POST /packets），
// 也提供拣货/补货/清点/借库/设备联调的业务 API。无第三方依赖。

import { createServer } from 'node:http';
import { DevicePoller } from './device-client.mjs';

const MAX_BODY = 2 * 1024 * 1024;

function sendJson(res, status, value) {
  const body = JSON.stringify(value, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'access-control-allow-origin': '*',
    'access-control-allow-methods': 'GET,POST,OPTIONS',
    'access-control-allow-headers': 'content-type',
  });
  res.end(body);
}

function sendError(res, err) {
  const status = Number.isInteger(err?.status) ? err.status : 500;
  if (status >= 500) console.error('[api]', err);
  sendJson(res, status, { error: { code: err?.code ?? 'internal', message: err?.message ?? '内部错误' } });
}

async function readBody(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY) throw Object.assign(new Error('请求体过大'), { status: 413, code: 'body-too-large' });
    chunks.push(chunk);
  }
  if (!chunks.length) return {};
  const text = Buffer.concat(chunks).toString('utf8');
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === 'object' ? parsed : {};
  } catch {
    throw Object.assign(new Error('请求体不是合法 JSON'), { status: 400, code: 'invalid-json' });
  }
}

export class DeviceHub {
  constructor(store) { this.store = store; this.pollers = new Map(); }
  list() { return [...this.pollers.values()].map(p => p.status()); }
  connect(spec) {
    const name = spec.name ?? `${spec.role ?? 'peer'}-${spec.port}`;
    if (this.pollers.has(name)) {
      this.pollers.get(name).stop();
      this.pollers.delete(name);
    }
    const poller = new DevicePoller({
      name, role: spec.role ?? 'peer', host: spec.host ?? '127.0.0.1', port: spec.port,
      streams: spec.streams ?? [], store: this.store, intervalMs: spec.intervalMs ?? 1000,
    });
    poller.on('error', () => { /* 状态已写入 store；日志由轮询器统计 */ });
    this.pollers.set(name, poller);
    this.store.setPeerStatus(name, { status: 'connecting', role: poller.role, peer: poller.peer, streams: poller.streams });
    poller.start();
    return poller.status();
  }
  async command(name, id, data) {
    const poller = this.pollers.get(name);
    if (!poller) throw Object.assign(new Error(`未连接的设备对端：${name}`), { status: 404, code: 'peer-not-found' });
    if (!id) throw Object.assign(new Error('命令需要 id'), { status: 400, code: 'bad-request' });
    return poller.command(id, data ?? {});
  }
  close() { for (const p of this.pollers.values()) p.stop(); }
}

export function createApiServer(store, { deviceHub } = {}) {
  const hub = deviceHub ?? new DeviceHub(store);

  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://127.0.0.1');
      const path = url.pathname;
      const q = url.searchParams;
      if (req.method === 'OPTIONS') { res.writeHead(204, { 'access-control-allow-origin': '*', 'access-control-allow-methods': 'GET,POST,OPTIONS', 'access-control-allow-headers': 'content-type' }); res.end(); return; }
      const body = ['POST', 'PUT', 'PATCH'].includes(req.method) ? await readBody(req) : {};
      const route = matchRoute(req.method, path);
      if (!route) { sendJson(res, 404, { error: { code: 'not-found', message: `无此路由：${req.method} ${path}` } }); return; }
      await route.handle({ req, res, url, q, body, store, hub, sendJson });
    } catch (err) {
      if (!res.headersSent) sendError(res, err);
      else res.destroy();
    }
  });

  return { server, hub };
}

function matchRoute(requestMethod, path) {
  const routes = [
    ['GET', '/api/health', ctx => ctx.sendJson(ctx.res, 200, { ok: true, service: 'pharmacy-rfid-fulfilment', time: new Date().toISOString() })],
    ['GET', '/', ctx => ctx.sendJson(ctx.res, 200, { service: 'pharmacy-rfid-fulfilment', api: '/api/snapshot', docs: 'README.md' })],

    // 设备来件（device-feed.mjs send 约定）
    ['POST', '/packets', ({ body, store, sendJson, res }) => {
      if (!body || typeof body.stream !== 'string' || !Object.hasOwn(body, 'record')) {
        throw Object.assign(new Error('需要 {stream, record}'), { status: 400, code: 'bad-packet' });
      }
      const result = store.ingestPacket(body.stream, body.record, { source: 'http:/packets' });
      sendJson(res, 200, { ok: true, stream: body.stream, ...result });
    }],

    // 总览
    ['GET', '/api/snapshot', ({ store, sendJson, res }) => sendJson(res, 200, store.snapshot())],
    ['GET', '/api/report', ({ store, sendJson, res }) => sendJson(res, 200, store.snapshot())],

    // 新拣货单 / 试算
    ['GET', '/api/orders', ({ store, sendJson, res }) => sendJson(res, 200, { orders: [...store.db.orders.values()].map(o => store.getOrderView(o.id)) })],
    ['POST', '/api/orders', ({ body, store, sendJson, res }) => sendJson(res, 201, store.receiveOrder(body))],
    ['GET', '/api/orders/:id', ({ params, store, sendJson, res }) => sendJson(res, 200, store.getOrderView(params.id))],
    ['POST', '/api/evaluate', ({ body, store, sendJson, res }) => sendJson(res, 200, { evaluations: store.evaluateBody(body) })],
    ['GET', '/api/needs', ({ store, sendJson, res }) => sendJson(res, 200, { needs: [...store.db.needs.values()] })],
    // 也接受 inputs.json 中 need 记录形状的单条分批需求（顶层即一行）。
    ['POST', '/api/needs', ({ body, store, sendJson, res }) => sendJson(res, 201, store.receiveOrder(body))],

    // 标签主数据
    ['GET', '/api/tags', ({ store, sendJson, res }) => sendJson(res, 200, { tags: [...store.db.tags.values()] })],
    ['POST', '/api/tags', ({ body, store, sendJson, res }) => sendJson(res, 201, store.registerTag(body))],

    // 货道 / 覆盖 / 歧义
    ['GET', '/api/trays', ({ store, sendJson, res }) => {
      const snap = store.snapshot();
      sendJson(res, 200, { trays: snap.trayViews, unattributed: snap.trayUnattributed })
    }],
    ['GET', '/api/trays/:id', ({ params, store, sendJson, res }) => {
      const snap = store.snapshot();
      const view = snap.trayViews.find(t => t.tray === params.id);
      if (!view) throw Object.assign(new Error(`未知货道：${params.id}`), { status: 404, code: 'not-found' });
      sendJson(res, 200, { tray: view, packages: snap.packages.filter(p => p.evidence.some(e => e.tray === params.id)) });
    }],
    ['GET', '/api/coverage', ({ store, sendJson, res }) => sendJson(res, 200, store.snapshot().coverage)],
    ['GET', '/api/ambiguity', ({ store, sendJson, res }) => {
      const snap = store.snapshot();
      sendJson(res, 200, { groups: snap.uncertainGroups, trayUnattributed: snap.trayUnattributed });
    }],
    ['GET', '/api/shortages', ({ store, sendJson, res }) => {
      const snap = store.snapshot();
      const shortages = snap.evaluations.filter(e => e.gap > 0).map(e => ({
        demandKey: e.demandKey, scope: e.scope, orderId: e.orderId, taskId: e.taskId, line: e.line,
        status: e.status, gap: e.gap, unresolvedAssets: e.unresolvedAssets,
      }));
      sendJson(res, 200, { shortages, restockTasks: snap.restockTasks });
    }],

    // 拣货任务与手持机
    ['GET', '/api/pick-tasks', ({ store, sendJson, res }) => sendJson(res, 200, { tasks: [...store.db.tasks.values()].map(t => store.getTaskView(t.id)) })],
    ['GET', '/api/pick-tasks/:id', ({ params, store, sendJson, res }) => sendJson(res, 200, store.getTaskView(params.id))],
    ['POST', '/api/pick-tasks/:id/claim', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.claimTask(params.id, body))],
    ['GET', '/api/pick-tasks/:id/bundle', ({ params, store, sendJson, res }) => sendJson(res, 200, store.offlineBundle(params.id))],
    ['POST', '/api/pick-tasks/:id/confirm', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.confirmPick(params.id, body))],
    ['POST', '/api/handheld/scans', ({ body, store, sendJson, res }) => sendJson(res, 201, store.postScan(body))],
    ['GET', '/api/vouchers', ({ q, store, sendJson, res }) => {
      let vouchers = [...store.db.vouchers.values()];
      if (q.get('tag')) vouchers = vouchers.filter(v => v.tag === q.get('tag'));
      if (q.get('pick')) vouchers = vouchers.filter(v => v.pick === q.get('pick') || v.taskId === q.get('pick'));
      sendJson(res, 200, { vouchers });
    }],
    ['GET', '/api/vouchers/:id', ({ params, store, sendJson, res }) => {
      const v = store.db.vouchers.get(params.id);
      if (!v) throw Object.assign(new Error(`凭证不存在：${params.id}`), { status: 404, code: 'not-found' });
      sendJson(res, 200, v);
    }],

    // 补货任务与回执
    ['GET', '/api/restock-tasks', ({ store, sendJson, res }) => sendJson(res, 200, { restockTasks: [...store.db.restockTasks.values()] })],
    ['POST', '/api/restock-tasks', ({ body, store, sendJson, res }) => sendJson(res, 201, store.createRestockTask(body))],
    ['GET', '/api/restock-tasks/:id', ({ params, store, sendJson, res }) => {
      const rt = store.db.restockTasks.get(params.id);
      if (!rt) throw Object.assign(new Error(`补货任务不存在：${params.id}`), { status: 404, code: 'not-found' });
      sendJson(res, 200, rt);
    }],
    ['POST', '/api/restock-tasks/:id/assign', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.assignRestock(params.id, body))],
    ['POST', '/api/restock-tasks/:id/receipts', ({ params, body, store, sendJson, res }) => {
      const rt = store.db.restockTasks.get(params.id);
      if (!rt) throw Object.assign(new Error(`补货任务不存在：${params.id}`), { status: 404, code: 'not-found' });
      const move = store.addMove({ ...body, tray: body.tray ?? rt.tray });
      sendJson(res, 201, { restockTaskId: params.id, ...move });
    }],
    ['GET', '/api/moves', ({ store, sendJson, res }) => sendJson(res, 200, { moves: [...store.db.moves.values()] })],
    ['POST', '/api/moves', ({ body, store, sendJson, res }) => sendJson(res, 201, store.addMove(body))],

    // 暂收分拣箱
    ['GET', '/api/totes', ({ store, sendJson, res }) => sendJson(res, 200, { totes: store.snapshot().totes.map(t => store.getToteView(t.id)) })],
    ['POST', '/api/totes', ({ body, store, sendJson, res }) => sendJson(res, 201, store.createTote(body))],
    ['GET', '/api/totes/:id', ({ params, store, sendJson, res }) => sendJson(res, 200, store.getToteView(params.id))],
    ['POST', '/api/totes/:id/open', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.openTote(params.id, body))],
    ['POST', '/api/totes/:id/inspect', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.inspectTote(params.id, body))],

    // 清点
    ['GET', '/api/counts', ({ store, sendJson, res }) => sendJson(res, 200, { counts: store.db.counts })],
    ['POST', '/api/counts', ({ body, store, sendJson, res }) => { store.submitCount(body); sendJson(res, 201, { ok: true }); }],
    ['GET', '/api/count-sessions', ({ store, sendJson, res }) => sendJson(res, 200, { sessions: [...store.db.countSessions.values()] })],
    ['POST', '/api/count-sessions', ({ body, store, sendJson, res }) => sendJson(res, 201, store.startCountSession(body))],
    ['GET', '/api/count-sessions/:id', ({ params, store, sendJson, res }) => {
      const s = store.db.countSessions.get(params.id);
      if (!s) throw Object.assign(new Error(`清点任务不存在：${params.id}`), { status: 404, code: 'not-found' });
      sendJson(res, 200, s);
    }],
    ['POST', '/api/count-sessions/:id/submit', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.submitCountSession(params.id, body))],

    // 借库
    ['GET', '/api/borrows', ({ store, sendJson, res }) => sendJson(res, 200, { borrows: [...store.db.borrows.values()] })],
    ['POST', '/api/borrows', ({ body, store, sendJson, res }) => sendJson(res, 201, store.createBorrow(body))],
    ['POST', '/api/borrows/:id/verify', ({ params, body, store, sendJson, res }) => sendJson(res, 200, store.verifyBorrow(params.id, body))],

    // 设备对端（TCP 联调）
    ['GET', '/api/devices/peers', ({ hub, sendJson, res }) => sendJson(res, 200, { peers: hub.list() })],
    ['POST', '/api/devices/peers', ({ body, hub, sendJson, res }) => sendJson(res, 201, hub.connect(body))],
    ['POST', '/api/devices/peers/:name/command', ({ params, body, hub, sendJson, res }) =>
      hub.command(params.name, body.id, body.data).then(ack => sendJson(res, 200, { ok: true, ack }))],
  ];

  for (const [routeMethod, pattern, handle] of routes) {
    if (routeMethod !== requestMethod) continue;
    const patternParts = pattern.split('/');
    const pathParts = path.split('/');
    if (patternParts.length !== pathParts.length) continue;
    const params = {};
    let ok = true;
    for (let i = 0; i < patternParts.length; i++) {
      if (patternParts[i].startsWith(':')) params[patternParts[i].slice(1)] = decodeURIComponent(pathParts[i]);
      else if (patternParts[i] !== pathParts[i]) { ok = false; break; }
    }
    if (ok) return { handle: (ctx) => handle({ ...ctx, params }) };
  }
  return null;
}
