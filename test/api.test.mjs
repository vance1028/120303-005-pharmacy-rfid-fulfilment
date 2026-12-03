import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { startServer } from '../server.mjs';

const inputsUrl = new URL('../inputs.json', import.meta.url);
const inputsPath = fileURLToPath(inputsUrl);

async function withServer(t, fn) {
  const ctx = await startServer({ inputPath: inputsUrl, port: 0, host: '127.0.0.1' });
  t.after(async () => {
    ctx.hub.close();
    await new Promise(resolve => ctx.server.close(resolve));
  });
  const base = `http://127.0.0.1:${ctx.port}`;
  const call = async (method, path, body) => {
    const res = await fetch(base + path, {
      method,
      headers: { 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    let json = null;
    try { json = text ? JSON.parse(text) : null; } catch { json = { raw: text }; }
    return { status: res.status, json };
  };
  await fn({ ctx, base, call });
}

test('HTTP 健康检查与种子总览', async t => {
  await withServer(t, async ({ call }) => {
    const health = await call('GET', '/api/health');
    assert.equal(health.status, 200);
    assert.equal(health.json.ok, true);
    const snap = await call('GET', '/api/snapshot');
    assert.equal(snap.status, 200);
    assert.ok(snap.json.evaluations.length >= 3);
    const a8 = snap.json.evaluations.find(e => e.demandKey === 'order:a8:a8');
    assert.equal(a8.status, 'fulfillable');
    const trays = await call('GET', '/api/trays');
    const t2 = trays.json.trays.find(x => x.tray === 'tray-2');
    assert.equal(t2.unattributedCount, 1);
    assert.equal(t2.unattributed[0].tag, 'T1');
  });
});

test('POST /packets 接收设备来件并按指纹幂等，未知流 400', async t => {
  await withServer(t, async ({ call }) => {
    const packet = { stream: 'observations', record: { window: 40, zone: 'z4', tags: ['T3'] } };
    const r1 = await call('POST', '/packets', packet);
    assert.equal(r1.status, 200);
    assert.equal(r1.json.duplicate, false);
    const r2 = await call('POST', '/packets', packet);
    assert.equal(r2.json.duplicate, true);
    const bad = await call('POST', '/packets', { stream: 'no-such-stream', record: {} });
    assert.equal(bad.status, 400);
    const snap = await call('GET', '/api/snapshot');
    assert.ok(snap.json.packages.find(p => p.tag === 'T3').evidence.some(e => e.window === 40));
  });
});

test('HTTP 全链路：R 独立缺货 → 补货暂收分拣 → 立即服务 p5 → 手持确认 → 凭证可查', async t => {
  await withServer(t, async ({ call }) => {
    const tag = await call('POST', '/api/tags', { tag: 'T4', sku: 'R', grams: [140, 146], lot: 'R-3' });
    assert.equal(tag.status, 201);
    const rt = await call('POST', '/api/restock-tasks', { id: 'rt-r', sku: 'R', qty: 1, tray: 'tray-3', reason: 'independent-shortage' });
    assert.equal(rt.status, 201);

    const tote = await call('POST', '/api/totes', { id: 'tote-r', tray: 'tray-3', declaredTags: ['T4'], restockTaskId: 'rt-r' });
    assert.equal(tote.json.opened, false);
    assert.equal(tote.json.pieces[0].inspected, false);
    const opened = await call('POST', '/api/totes/tote-r/open', {});
    assert.equal(opened.json.opened, true);
    const insp = await call('POST', '/api/totes/tote-r/inspect', { tag: 'T4', device: 'scanner-3' });
    assert.equal(insp.status, 200);
    assert.equal(insp.json.pieces[0].inspected, true);

    // 完成的件立即分配给积欠的 p5
    const p5 = await call('GET', '/api/pick-tasks/p5');
    assert.equal(p5.status, 200);
    assert.ok(p5.json.occupations.some(o => o.tag === 'T4' && o.state === 'active'));

    const claim = await call('POST', '/api/pick-tasks/p5/claim', { device: 'g2', by: 'picker-2' });
    assert.equal(claim.status, 200);
    assert.equal(claim.json.offline, true);
    assert.ok(claim.json.occupiedTags.some(x => x.tag === 'T4'));

    // 错标签确认 409
    const wrong = await call('POST', '/api/pick-tasks/p5/confirm', { tag: 'T3', device: 'g2' });
    assert.equal(wrong.status, 409);
    assert.equal(wrong.json.error.code, 'tag-not-occupied-for-task');

    const conf = await call('POST', '/api/pick-tasks/p5/confirm',
      { tag: 'T4', device: 'g2', scan: { id: 'scan-r1', offline: true, atWindow: 5 } });
    assert.equal(conf.status, 200);
    assert.equal(conf.json.task.task.status, 'done');

    const vouchers = await call('GET', '/api/vouchers?tag=T4');
    assert.ok(vouchers.json.vouchers.some(v => v.kind === 'pick-confirmed-outbound' && v.taskId === 'p5'));
    // 原始手持扫描凭证同样可查
    const scan = await call('GET', '/api/vouchers?pick=p5');
    assert.ok(scan.json.vouchers.some(v => v.id === 'proof:scan-r1'));

    const rtAfter = await call('GET', '/api/restock-tasks/rt-r');
    assert.equal(rtAfter.json.status, 'completed');
  });
});

test('HTTP 清点会话前后视图与受阻补货放行；p4 承诺不被撤销', async t => {
  await withServer(t, async ({ call }) => {
    const session = await call('POST', '/api/count-sessions', { id: 'cs-1', trays: ['tray-1'], operator: 'checker-1' });
    assert.equal(session.status, 201);
    assert.equal(session.json.before[0].coverageLost, true);
    assert.ok(session.json.before[0].protectedCommits.some(p => p.taskId === 'p4'));

    const submit = await call('POST', '/api/count-sessions/cs-1/submit', {
      atWindow: 4, counts: [{ tray: 'tray-1', tags: [], operator: 'checker-1' }],
    });
    assert.equal(submit.status, 200);
    assert.equal(submit.json.after[0].confirmedEmpty, true);
    assert.ok(submit.json.after[0].protectedCommits.some(p => p.taskId === 'p4' && p.tag === 'T1'));

    const rts = await call('GET', '/api/restock-tasks');
    const a7rt = rts.json.restockTasks.find(r => r.lot === 'A-4');
    assert.equal(a7rt.readiness, 'actionable');

    const p4 = await call('GET', '/api/pick-tasks/p4');
    assert.equal(p4.json.task.status, 'in-hand');
    assert.ok(p4.json.occupations.some(o => o.tag === 'T1' && o.state === 'active'));
  });
});

test('HTTP 接收新拣货单：固定批号不被同品种封签替换', async t => {
  await withServer(t, async ({ call }) => {
    const created = await call('POST', '/api/orders', {
      id: 'ord-lot',
      lines: [{ id: 'L1', sku: 'Q', qty: 1, mode: 'fixed-lot', lot: 'A-4', tray: 'tray-1' }],
    });
    assert.equal(created.status, 201);
    const ev = created.json.evaluations[0];
    assert.equal(ev.status, 'blocked');
    assert.ok(!ev.candidates.some(c => c.tag === 'T2'));

    const dry = await call('POST', '/api/evaluate', {
      lines: [{ sku: 'Q', qty: 2, mode: 'same-sku' }],
    });
    assert.equal(dry.status, 200);
    // 试算不落状态：T2 已被 a8 占用、T1 被 p4 占用，因此 qty2 无可用计划
    assert.equal(dry.json.evaluations[0].plan.length, 0);
  });
});

test('HTTP 设备对端：经 API 连接 TCP 替身并下发 command，返回 transport-ack', async t => {
  const peerPath = fileURLToPath(new URL('../tools/fixture-peer.mjs', import.meta.url));
  const peer = spawn(process.execPath, [peerPath, inputsPath, '0'], { stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(peer, 'exit');
  t.after(async () => { peer.kill(); await exited; });
  const stdout = createInterface({ input: peer.stdout });
  const readyLine = JSON.parse((await once(stdout, 'line'))[0]);
  assert.ok(readyLine.port);

  await withServer(t, async ({ call }) => {
    const connect = await call('POST', '/api/devices/peers', {
      name: 'reader-test', role: 'reader', host: '127.0.0.1', port: readyLine.port,
      streams: ['crossAisle'], intervalMs: 200,
    });
    assert.equal(connect.status, 201);
    // 等待轮询至少完成一轮
    await waitFor(async () => {
      const peers = await call('GET', '/api/devices/peers');
      const p = peers.json.peers.find(x => x.name === 'reader-test');
      return p && p.stats.polls > 0;
    }, 5000);

    const cmd = await call('POST', '/api/devices/peers/reader-test/command',
      { id: 'wire-api-1', data: { kind: 'sample' } });
    assert.equal(cmd.status, 200);
    assert.equal(cmd.json.ack.kind, 'transport-ack');
    assert.equal(cmd.json.ack.id, 'wire-api-1');
  });
});

async function waitFor(fn, timeoutMs) {
  const start = Date.now();
  let lastError;
  while (Date.now() - start < timeoutMs) {
    try { if (await fn()) return; } catch (e) { lastError = e; }
    await new Promise(r => setTimeout(r, 50));
  }
  throw lastError ?? new Error('waitFor 超时');
}
