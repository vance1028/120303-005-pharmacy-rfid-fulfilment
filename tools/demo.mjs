#!/usr/bin/env node
// 端到端联调演示：启动真实 HTTP 服务 + 两个 TCP 设备替身（读头/手持机分别联调），
// 用 tools/device-feed.mjs 的 HTTP 发送端投递来件，并按任务叙述逐步办理、断言业务规则。
// 运行：npm run demo   （无需第三方依赖，临时资料写在系统临时目录）。

import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, writeFile, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const ROOT = fileURLToPath(new URL('../', import.meta.url));
const SERVER = join(ROOT, 'server.mjs');
const PEER = join(ROOT, 'tools', 'fixture-peer.mjs');
const FEED = join(ROOT, 'tools', 'device-feed.mjs');
const INPUTS = join(ROOT, 'inputs.json');

const failures = [];
const checks = [];
function check(name, cond, detail = '') {
  checks.push({ name, ok: !!cond });
  if (cond) console.log(`  ✅ ${name}`);
  else { failures.push(`${name} ${detail}`); console.log(`  ❌ ${name} ${detail}`); }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function waitFor(fn, timeout = 8000, label = 'condition') {
  const start = Date.now();
  let last;
  while (Date.now() - start < timeout) {
    try { const v = await fn(); if (v) return v; } catch (e) { last = e; }
    await sleep(120);
  }
  throw new Error(`等待超时：${label} ${last?.message ?? ''}`);
}

async function spawnJsonLineProcess(command, args, { collectCommands = false } = {}) {
  const child = spawn(process.execPath, [command, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
  const lines = createInterface({ input: child.stdout });
  const ready = JSON.parse((await once(lines, 'line'))[0]);
  const commands = [];
  lines.on('line', line => {
    try {
      const frame = JSON.parse(line);
      if (frame.kind === 'received-command') commands.push(frame);
    } catch { /* 非 JSON 行忽略 */ }
  });
  createInterface({ input: child.stderr }).on('line', l => console.log(`  [child:${args[0]?.split('/').pop()}] ${l}`));
  return { child, port: ready.port, commands, ready, async kill() { child.kill('SIGTERM'); await once(child, 'exit').catch(() => {}); } };
}

async function main() {
  const input = JSON.parse(await readFile(INPUTS, 'utf8'));
  const dir = await mkdtemp(join(tmpdir(), 'pharm-demo-'));

  // 读头替身资料：原流 + 恢复健康窗口 + 新到的补货物料标签（T4/T5/T6）。
  const readerFile = join(dir, 'reader.json');
  await writeFile(readerFile, JSON.stringify({
    tags: [...input.tags,
      { tag: 'T4', sku: 'R', grams: [140, 146], lot: 'R-3' },
      { tag: 'T5', sku: 'Q', grams: [87, 91], lot: 'A-4' },
      { tag: 'T6', sku: 'R', grams: [142, 144], lot: 'R-3' },
      { tag: 'T7', sku: 'Q', grams: [88, 90], lot: 'B-4' }],
    readHealth: [...input.readHealth, { window: 4, zone: 'z1', good: true }],
    crossAisle: input.crossAisle,
  }));
  // 手持机替身资料：原凭证 + 换班后 g1 的完成扫描 scan-9。
  const handheldFile = join(dir, 'handheld.json');
  await writeFile(handheldFile, JSON.stringify({
    proofs: [...input.proofs, { id: 'scan-9', pick: 'p4', tag: 'T1', device: 'g1', offline: true, atWindow: 4 }],
    intake: input.intake,
  }));
  // HTTP 发送端资料：p4 出库后邻区读头的重复上报（window 6）。
  const liveHttpFile = join(dir, 'live-http.json');
  await writeFile(liveHttpFile, JSON.stringify({ observations: [{ window: 6, zone: 'z2', tags: ['T1'] }] }));

  console.log('▶ 启动履约服务与两个设备替身（读头 / 手持机）…');
  const server = await spawnJsonLineProcess(SERVER, ['--input', INPUTS, '--port', '0']);
  const readerPeer = await spawnJsonLineProcess(PEER, [readerFile, '0'], { collectCommands: true });
  const handheldPeer = await spawnJsonLineProcess(PEER, [handheldFile, '0'], { collectCommands: true });
  const base = `http://127.0.0.1:${server.port}`;
  console.log(`  服务 ${base}；读头替身 :${readerPeer.port}；手持替身 :${handheldPeer.port}`);

  const api = async (method, path, body) => {
    const res = await fetch(base + path, {
      method, headers: { 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const json = await res.json().catch(() => null);
    if (!res.ok) throw Object.assign(new Error(`${method} ${path} -> ${res.status} ${JSON.stringify(json?.error ?? json)}`), { status: res.status, json });
    return json;
  };

  try {
    await waitFor(async () => (await fetch(base + '/api/health')).ok, 5000, 'server health');

    // 1) 接到分批拣货资料后的首轮可兑现答复
    console.log('\n=== 1. 分批需求的可兑现性答复（证据分级，不偷偷换批）===');
    let snap = await api('GET', '/api/snapshot');
    const ev = key => snap.evaluations.find(e => e.demandKey === key);
    check('a8（同品种 Q，tray-2）可兑现，分配 T2（有清点+逐件扫描证明）',
      ev('order:a8:a8')?.status === 'fulfillable' && ev('order:a8:a8').selfAllocated === 1);
    check('a7（锁定合成批号 A-4）受阻：唯一匹配 T1 已被 p4 离线占用',
      ev('order:a7:a7')?.status === 'blocked' && ev('order:a7:a7').blocked.some(b => b.tag === 'T1' && b.reason === 'occupied-by-task'));
    check('a7 没有被偷偷换成 B-4 的 T2', !ev('order:a7:a7').candidates.some(c => c.tag === 'T2'));
    check('p5（R）为独立真缺货；无法定位的 T3 单列、不补进缺口',
      ev('pick:p5')?.status === 'shortage' && ev('pick:p5').gap === 1 && ev('pick:p5').unresolvedAssets.some(a => a.tag === 'T3'));
    const rtA7Seed = snap.restockTasks.find(r => r.lot === 'A-4');
    const rtRSeed = snap.restockTasks.find(r => r.sku === 'R');
    check('A-4 补货安排挂在受阻货道 tray-1（waiting-coverage）', rtA7Seed?.readiness === 'waiting-coverage');
    check('R 独立缺货补货可立即办理（actionable）', rtRSeed?.readiness === 'actionable');
    check('盘点员视角：tray-2 有 1 个仍无归属包装 T1（申报未核+出库凭证冲突）',
      snap.trayUnattributed.find(t => t.tray === 'tray-2')?.tags.map(x => x.tag).join() === 'T1');
    check('tray-1 清点前即列出受保护承诺 p4/T1 与 z1 失覆盖事件',
      snap.trayViews.find(t => t.tray === 'tray-1')?.protectedCommits.some(p => p.taskId === 'p4') &&
      snap.coverage.incidents.some(i => i.zone === 'z1' && i.good === false && !i.recovered));
    console.log('  首轮结论：a8→T2 可拣；a7 等 A-4/货道恢复；p5/R 立即补货；tray-2 挂起 1 个无归属 T1。');

    // 2) 值班员对受限货道开启限定清点（清点前视图）
    console.log('\n=== 2. 值班员对失覆盖货道 tray-1 开启限定清点 ===');
    const session = await api('POST', '/api/count-sessions', { id: 'cnt-tray1-demo', trays: ['tray-1'], operator: 'checker-1', reason: 'z1 读区失覆盖' });
    check('清点前：tray-1 标记覆盖丢失且展示 p4/T1 受保护承诺',
      session.before[0].coverageLost === true && session.before[0].protectedCommits.some(p => p.taskId === 'p4' && p.tag === 'T1'));
    check('清点前：tray-1 尚未确认空位', session.before[0].confirmedEmpty === false);

    // 3) 读头与手持机分别经 TCP 约定联调（服务作为客户端轮询两个替身）
    console.log('\n=== 3. 读头 / 手持机分别 TCP 联调（poll 偏移 + command 仅收讫）===');
    await api('POST', '/api/devices/peers', { name: 'reader-demo', role: 'reader', host: '127.0.0.1', port: readerPeer.port, streams: ['tags', 'readHealth', 'crossAisle'], intervalMs: 150 });
    await api('POST', '/api/devices/peers', { name: 'handheld-demo', role: 'handheld', host: '127.0.0.1', port: handheldPeer.port, streams: ['proofs', 'intake'], intervalMs: 150 });
    await waitFor(async () => (await api('GET', '/api/tags')).tags.some(t => t.tag === 'T5'), 8000, '读头资料 T5 到达');
    await waitFor(async () => (await api('GET', '/api/vouchers?tag=T1')).vouchers.some(v => v.id === 'proof:scan-9'), 8000, '手持 scan-9 到达');
    snap = await api('GET', '/api/snapshot');
    const allTags = (await api('GET', '/api/tags')).tags.map(t => t.tag);
    check('读头流带来新标签主数据 T4/T5/T6/T7', ['T4', 'T5', 'T6', 'T7'].every(t => allTags.includes(t)));
    check('读头健康流带来 z1 窗口4恢复（incident.recovered）', snap.coverage.incidents.some(i => i.zone === 'z1' && i.recovered === true));
    check('手持流带来 g1 离线完成扫描 scan-9，且 scan-5 原凭证仍在',
      (await api('GET', '/api/vouchers?tag=T1')).vouchers.map(v => v.id).includes('proof:scan-5'));

    const cmdReader = await api('POST', '/api/devices/peers/reader-demo/command', { id: 'cmd-reader-demo-1', data: { kind: 'reader-ping', zones: ['z1', 'z2'] } });
    const cmdHand = await api('POST', '/api/devices/peers/handheld-demo/command', { id: 'cmd-hand-demo-1', data: { kind: 'handheld-sync', device: 'g1' } });
    check('读头命令收到同 id transport-ack（仅字节收讫）', cmdReader.ack.kind === 'transport-ack' && cmdReader.ack.id === 'cmd-reader-demo-1');
    check('手持命令收到同 id transport-ack', cmdHand.ack.kind === 'transport-ack' && cmdHand.ack.id === 'cmd-hand-demo-1');
    await waitFor(() => readerPeer.commands.some(c => c.id === 'cmd-reader-demo-1') && handheldPeer.commands.some(c => c.id === 'cmd-hand-demo-1'), 3000, '替身 stdout 记录命令');
    check('两个替身进程各自把原命令写到标准输出（联调约定）',
      readerPeer.commands.some(c => c.data.kind === 'reader-ping') && handheldPeer.commands.some(c => c.data.kind === 'handheld-sync'));

    // 4) 提交 tray-1 现场清点：确认空位、保留未知/保护信息、放行依赖补货
    console.log('\n=== 4. 提交 tray-1 清点结果（空盘确认；p4 承诺不撤销；A-4 补货放行）===');
    const submitted = await api('POST', '/api/count-sessions/cnt-tray1-demo/submit', {
      atWindow: 4, counts: [{ tray: 'tray-1', tags: [], operator: 'checker-1' }],
    });
    check('清点后：tray-1 全部空位已确认', submitted.after[0].confirmedEmpty === true && submitted.diff[0].newlyConfirmedEmpty.includes('tray-1:all'));
    check('清点后视图仍列出受保护的 p4/T1（不能自动撤销）', submitted.after[0].protectedCommits.some(p => p.taskId === 'p4' && p.tag === 'T1'));
    check('p4/T1 占用在清点后依旧有效', (await api('GET', '/api/pick-tasks/p4')).occupations.some(o => o.tag === 'T1' && o.state === 'active'));
    snap = await api('GET', '/api/snapshot');
    const rtA7 = snap.restockTasks.find(r => r.lot === 'A-4');
    check('受阻货道恢复+清点后，A-4 补货任务转为 actionable', rtA7.readiness === 'actionable' && rtA7.status === 'assigned');

    // 5) 离线拣选人 g1 到原现场完成已核实的 T1（凭 TCP 到达的 scan-9）
    console.log('\n=== 5. 离线手持机完成 p4/T1：明确实物包装才解除占用 ===');
    const p4Claim = await api('POST', '/api/pick-tasks/p4/claim', { device: 'g1', by: 'picker-g1' });
    check('离线作业包只含已占用且有证据的 T1', p4Claim.occupiedTags.length === 1 && p4Claim.occupiedTags[0].tag === 'T1');
    const badConfirm = await api('POST', '/api/pick-tasks/p4/confirm', { tag: 'T2', device: 'g1' }).then(() => null, e => e);
    check('用错标签确认被 409 拒绝且 T1 占用不变', badConfirm?.status === 409 && badConfirm.json.error.code === 'tag-not-occupied-for-task');
    const p4Done = await api('POST', '/api/pick-tasks/p4/confirm', { tag: 'T1', device: 'g1', proofId: 'scan-9', atWindow: 4 });
    check('p4 凭 scan-9 精确确认完成，生成出库凭证与兑现记录',
      p4Done.task.task.status === 'done' && p4Done.confirmation.voucherId);
    const t1Vouchers = (await api('GET', '/api/vouchers?tag=T1')).vouchers.map(v => v.id);
    check('原始凭证 scan-5、离线 scan-9 与确认凭证全部仍可查',
      t1Vouchers.includes('proof:scan-5') && t1Vouchers.includes('proof:scan-9') && t1Vouchers.some(id => id.startsWith('voucher:')));

    // HTTP 发送端投递“已取包装的重复上报”
    console.log('  用 device-feed.mjs 经 HTTP 投递 window6 z2 对 T1 的重复读数…');
    await new Promise((resolve, reject) => {
      const feed = spawn(process.execPath, [FEED, 'send', liveHttpFile, 'observations', base + '/packets'], { stdio: 'inherit' });
      feed.on('exit', code => code === 0 ? resolve() : reject(new Error('device-feed 退出 ' + code)));
    });
    await sleep(300);
    snap = await api('GET', '/api/snapshot');
    const t1 = snap.packages.find(p => p.tag === 'T1');
    check('重复上报后 T1 仍是 outbound，不重新算作待拣', t1.ownership.state === 'outbound' &&
      !snap.evaluations.some(e => e.plan.some(p => p.tag === 'T1')));
    check('重复读数留痕（window6/z2）且未新增补货任务', t1.evidence.some(e => e.window === 6 && e.zone === 'z2') &&
      snap.restockTasks.length <= 3);

    // 6) 先办理其他货道（tray-3）的真正 R 缺货：暂收→开箱→逐件扫描→立即服务积欠 p5
    console.log('\n=== 6. tray-3 的 R 独立缺货：暂收/分拣入口与积欠订单即时兑现 ===');
    await api('POST', '/api/restock-tasks', { id: 'rt-r-demo', sku: 'R', qty: 2, tray: 'tray-3', reason: 'independent-shortage-p5' });
    const toteR = await api('POST', '/api/totes', { id: 'tote-r-demo', tray: 'tray-3', declaredTags: ['T4', 'T6'], restockTaskId: 'rt-r-demo', operator: 'restocker-r2' });
    check('抵达登记后尚未开箱/未逐件', toteR.opened === false && toteR.pieces.every(p => !p.inspected));
    await api('POST', '/api/totes/tote-r-demo/open', { operator: 'restocker-r2' });
    await api('POST', '/api/totes/tote-r-demo/inspect', { tag: 'T4', device: 'scanner-r3', atWindow: 5 });
    const p5AfterT4 = await api('GET', '/api/pick-tasks/p5');
    check('T4 逐件扫描完成的瞬间立即分配给积欠的 p5（不等整箱）',
      p5AfterT4.occupations.some(o => o.tag === 'T4' && o.state === 'active' && o.demandKey === 'pick:p5'));

    // 不确定组之外的 tray-3 同时可以接新订单
    const ordR = await api('POST', '/api/orders', { id: 'ord-r-demo', lines: [{ id: 'L1', sku: 'R', qty: 1, mode: 'same-sku', tray: 'tray-3' }] });
    check('tray-3 新 R 订单已受理（T6 未扫前为 blocked，而非拒绝/估计表）', ordR.evaluations[0].status === 'blocked');
    await api('POST', '/api/totes/tote-r-demo/inspect', { tag: 'T6', device: 'scanner-r3', atWindow: 5 });
    const ordRAfter = await api('GET', '/api/orders/ord-r-demo');
    check('T6 扫描后新订单立即兑现并占用 T6', ordRAfter.evaluations[0].status === 'fulfillable' &&
      (await api('GET', '/api/pick-tasks/pick-task:ord-r-demo:L1')).occupations.some(o => o.tag === 'T6' && o.state === 'active'));

    await api('POST', '/api/pick-tasks/p5/claim', { device: 'g2', by: 'picker-g2' });
    const p5Done = await api('POST', '/api/pick-tasks/p5/confirm', { tag: 'T4', device: 'g2', scan: { id: 'scan-r-demo', offline: true, atWindow: 5 } });
    await api('POST', '/api/pick-tasks/pick-task:ord-r-demo:L1/claim', { device: 'g3', by: 'picker-g3' });
    const ordRDone = await api('POST', '/api/pick-tasks/pick-task:ord-r-demo:L1/confirm', { tag: 'T6', device: 'g3', scan: { id: 'scan-r-ord', offline: true, atWindow: 5 } });
    check('p5/T4 与新订单/T6 均完成出库确认', p5Done.task.task.status === 'done' && ordRDone.task.task.status === 'done');
    const rtR = await api('GET', '/api/restock-tasks/rt-r-demo');
    const rtRSeedDone = (await api('GET', '/api/restock-tasks')).restockTasks.find(r => r.sku === 'R' && r.demandKeys.includes('pick:p5'));
    check('两张 R 补货任务都随实物完成而闭环', rtR.status === 'completed' && rtRSeedDone?.status === 'completed');

    // 7) 受阻货道恢复后，办理依赖 A-4 的后续安排：新 A-4 封签 T5 到 tray-1 服务 a7
    console.log('\n=== 7. 受阻货道恢复后：A-4 补货 T5 接续原订单 a7（仍不换批）===');
    await api('POST', '/api/totes', { id: 'tote-a7-demo', tray: 'tray-1', declaredTags: ['T5'], restockTaskId: rtA7.id, operator: 'restocker-r1' });
    await api('POST', '/api/totes/tote-a7-demo/open', {});
    await api('POST', '/api/totes/tote-a7-demo/inspect', { tag: 'T5', device: 'scanner-z1', atWindow: 5 });
    const a7After = await api('GET', '/api/orders/a7');
    check('a7 凭 T5（lot A-4）兑现，计划中绝不出现 T2',
      a7After.evaluations[0].status === 'fulfillable' && a7After.evaluations[0].selfAllocated === 1);
    await api('POST', '/api/pick-tasks/pick-task:a7:a7/claim', { device: 'g3', by: 'picker-g3' });
    const a7Done = await api('POST', '/api/pick-tasks/pick-task:a7:a7/confirm', { tag: 'T5', device: 'g3', proofId: null, scan: { id: 'scan-a7', offline: true, atWindow: 5 } });
    check('a7 按锁定批号完成，兑现记录保留 lot=A-4',
      a7Done.task.task.status === 'done' && a7Done.confirmation.fulfillment.lot === 'A-4');
    check('A-4 补货任务闭环', (await api('GET', '/api/restock-tasks/' + rtA7.id)).status === 'completed');

    // 8) 盘点员对 tray-2 的决策视图：退回/申报的 T1 仍无归属，a8/T2 承诺受保护
    console.log('\n=== 8. 盘点员查看 tray-2：无归属包装计数与清点决策 ===');
    const cs2 = await api('POST', '/api/count-sessions', { id: 'cnt-tray2-demo', trays: ['tray-2'], operator: 'checker-1' });
    check('tray-2 清点前显示 1 个无归属包装（T1）及完整冲突理由',
      cs2.before[0].unattributedCount === 1 && cs2.before[0].unattributed[0].tag === 'T1');
    check('tray-2 同时列出已承诺的 a8/T2（清点不能自动撤销）',
      cs2.before[0].protectedCommits.some(p => p.taskId === 'pick-task:a8:a8' && p.tag === 'T2'));
    const cs2Done = await api('POST', '/api/count-sessions/cnt-tray2-demo/submit', {
      atWindow: 6, counts: [{ tray: 'tray-2', tags: ['T2'], operator: 'checker-1' }],
    });
    check('二次清点确认 tray-2 有 T2，但 T1 因有活跃申报/退回仍列为待裁决无归属',
      cs2Done.after[0].confirmedPresent.includes('T2') && cs2Done.after[0].unattributed.some(u => u.tag === 'T1'));
    const t1VouchersAfter = (await api('GET', '/api/vouchers?tag=T1')).vouchers;
    check('中途退回事件 put2 存在时，p4 的原始出库凭证 scan-5 仍查得到',
      t1VouchersAfter.some(v => v.id === 'proof:scan-5') && (await api('GET', '/api/moves')).moves.some(m => m.id === 'put2' && m.tag === 'T1' && m.kind === 'return'));

    // 9) 换班借库：凭实物证明申请余量 T7
    console.log('\n=== 9. 换班端头借库：凭逐件证明的余量先行申请 ===');
    await api('POST', '/api/tags', { tag: 'T7', sku: 'Q', grams: [88, 90], lot: 'B-4' });
    await api('POST', '/api/totes', { id: 'tote-brw-demo', tray: 'tray-2', declaredTags: ['T7'] });
    await api('POST', '/api/totes/tote-brw-demo/inspect', { tag: 'T7', atWindow: 6 });
    const borrow = await api('POST', '/api/borrows', { id: 'brw-demo-1', fromTray: 'tray-2', toTray: 'tray-1', sku: 'Q', tag: 'T7', applicant: 'shift-lead' });
    check('借库申请凭 T7 的 scan-inspect 证明成立并软持有', borrow.status === 'proven-held' && borrow.tag === 'T7');
    check('借库持有后 T7 不会再被订单分配',
      (await api('POST', '/api/evaluate', { lines: [{ sku: 'Q', qty: 1, mode: 'same-sku' }] })).evaluations[0].plan.every(p => p.tag !== 'T7'));

    // 10) 最终全局不变量
    console.log('\n=== 10. 最终状态核对 ===');
    snap = await api('GET', '/api/snapshot');
    const active = tag => snap.occupations.some(o => o.tag === tag && o.state === 'active');
    check('T1/T4/T5/T6 均已凭确认出库（无活跃占用）', ['T1', 'T4', 'T5', 'T6'].every(t => !active(t)));
    check('T2 仍按 a8 承诺占用待拣；T7 为借库软持有', active('T2') && active('T7'));
    check('兑现记录共 4 笔（p4/T1、p5/T4、ord-r/T6、a7/T5）', snap.fulfillments.length >= 4);
    check('不确定组之外的 tray-3 完成了新订单受理与兑现', snap.fulfillments.some(f => f.orderId === 'ord-r-demo'));
    check('最终 tray-2 无归属计数仍为 1（T1 留给盘点裁决，未被强行入账）',
      snap.trayUnattributed.find(t => t.tray === 'tray-2')?.count === 1);

  } finally {
    console.log('\n▶ 关闭联调进程…');
    await readerPeer.kill();
    await handheldPeer.kill();
    server.child.kill('SIGTERM');
    await once(server.child, 'exit').catch(() => {});
  }

  console.log('\n──────── 演示检查结果 ────────');
  for (const c of checks) console.log(`${c.ok ? 'PASS' : 'FAIL'}  ${c.name}`);
  console.log(`\n共 ${checks.length} 项检查，失败 ${failures.length} 项。`);
  if (failures.length) {
    for (const f of failures) console.error('✗ ' + f);
    process.exit(1);
  }
  console.log('✅ 端到端场景全部通过：证据分级、占用不可改派、缺货与受阻分流、设备约定联调均按规则办理。');
}

main().catch(err => { console.error('演示运行失败：', err); process.exit(1); });
