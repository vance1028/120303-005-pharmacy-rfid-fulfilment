import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { writeFile, mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { pollStream, sendCommand, DevicePoller } from '../src/device-client.mjs';
import { Store } from '../src/store.mjs';

const peerPath = fileURLToPath(new URL('../tools/fixture-peer.mjs', import.meta.url));
const inputsPath = fileURLToPath(new URL('../inputs.json', import.meta.url));

async function spawnPeer(dataFile) {
  const file = typeof dataFile === 'string' ? dataFile : fileURLToPath(dataFile);
  const peer = spawn(process.execPath, [peerPath, file, '0'], { stdio: ['ignore', 'pipe', 'pipe'] });
  const exited = once(peer, 'exit');
  const stdout = createInterface({ input: peer.stdout });
  const stderr = createInterface({ input: peer.stderr });
  const ready = JSON.parse((await once(stdout, 'line'))[0]);
  const commands = [];
  stdout.on('line', line => {
    try { const frame = JSON.parse(line); if (frame.kind === 'received-command') commands.push(frame); } catch { /* ignore */ }
  });
  stderr.on('line', () => { /* 保留管道消费 */ });
  return { peer, port: ready.port, commands, async close() { peer.kill(); await exited; } };
}

test('TCP 轮询按偏移取页，command 仅得 transport-ack 且终端记录原命令', async t => {
  const peer = await spawnPeer(inputsPath);
  t.after(() => peer.close());
  const conn = { host: '127.0.0.1', port: peer.port };

  const page = await pollStream(conn, { stream: 'crossAisle', offset: 0, limit: 1 });
  assert.equal(page.records.length, 1);
  assert.equal(page.records[0].offset, 0);
  assert.equal(page.records[0].record.id, 'x7');
  assert.equal(page.complete, false);
  assert.equal(page.next, 1);

  const page2 = await pollStream(conn, { stream: 'crossAisle', offset: page.next, limit: 10 });
  assert.deepEqual(page2.records.map(r => r.record.id), ['x8']);
  assert.equal(page2.complete, true);

  const ack = await sendCommand(conn, { id: 'tcp-cmd-1', data: { op: 'read-now', zones: ['z1'] } });
  assert.deepEqual(ack, { kind: 'transport-ack', id: 'tcp-cmd-1' });
  await waitFor(() => peer.commands.some(c => c.id === 'tcp-cmd-1'));
  assert.deepEqual(peer.commands[0].data, { op: 'read-now', zones: ['z1'] });
});

test('DevicePoller 角色化轮询把新记录喂入 Store，重复记录按指纹忽略', async t => {
  // 构造一个手持机资料文件：包含原 proofs（与种子相同）+ 一条新的离线扫描。
  const input = JSON.parse(await readFile(inputsPath, 'utf8'));
  const dir = await mkdtemp(join(tmpdir(), 'peer-'));
  const handheldFile = join(dir, 'handheld.json');
  await writeFile(handheldFile, JSON.stringify({
    proofs: [...input.proofs, { id: 'scan-9', pick: 'p4', tag: 'T1', device: 'g1', offline: true }],
    intake: input.intake,
  }));

  const peer = await spawnPeer(handheldFile);
  t.after(() => peer.close());

  const store = new Store();
  store.loadSeed(input); // 已含 scan-5；scan-9 为新记录
  const poller = new DevicePoller({
    name: 'handheld-g1', role: 'handheld', host: '127.0.0.1', port: peer.port,
    streams: ['proofs'], store, intervalMs: 100, limit: 50,
  });
  t.after(() => poller.stop());
  poller.start();

  await waitFor(() => store.db.proofs.has('scan-9'), 5000);
  assert.equal(store.db.proofs.get('scan-9').tag, 'T1');
  assert.ok(store.db.vouchers.has('proof:scan-9'));
  // 原 scan-5 经 TCP 重放被指纹去重，不会产生重复凭证
  assert.equal([...store.db.proofs.keys()].filter(id => id === 'scan-5').length, 1);
  const status = poller.status();
  assert.ok(status.stats.polls > 0);
  assert.ok(status.offsets.proofs >= 2);

  const ack = await poller.command('poller-cmd-1', { kind: 'sync-queue' });
  assert.equal(ack.kind, 'transport-ack');
});

async function waitFor(fn, timeoutMs = 4000) {
  const start = Date.now();
  let err;
  while (Date.now() - start < timeoutMs) {
    try { if (await fn()) return; } catch (e) { err = e; }
    await new Promise(r => setTimeout(r, 40));
  }
  throw err ?? new Error('waitFor 超时');
}
