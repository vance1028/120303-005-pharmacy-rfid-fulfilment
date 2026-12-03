import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { Store } from '../src/store.mjs';

const file = new URL('../inputs.json', import.meta.url);
const input = JSON.parse(await readFile(file, 'utf8'));

async function seededStore() {
  const store = new Store();
  store.loadSeed(input);
  return store;
}

function evalByKey(snap, key) {
  return snap.evaluations.find(e => e.demandKey === key);
}

test('种子资料给出正确的首轮可兑现结论：a8 用 T2，a7 锁批受阻，p5 真缺货', async () => {
  const store = await seededStore();
  const snap = store.snapshot();

  const a7 = evalByKey(snap, 'order:a7:a7');
  assert.equal(a7.status, 'blocked');
  assert.equal(a7.gap, 1);
  assert.deepEqual(a7.plan, []);
  // 固定批号 A-4 绝不接受 T2（B-4）替换
  assert.ok(!a7.candidates.some(c => c.tag === 'T2'));
  assert.ok(a7.blocked.some(b => b.tag === 'T1' && b.reason === 'occupied-by-task'));

  const a8 = evalByKey(snap, 'order:a8:a8');
  assert.equal(a8.status, 'fulfillable');
  assert.equal(a8.selfAllocated, 1);
  const occT2 = store.db.occupations.get('T2');
  assert.equal(occT2.state, 'active');
  assert.equal(occT2.demandKey, 'order:a8:a8');
  assert.equal(occT2.taskId, 'pick-task:a8:a8');

  const p5 = evalByKey(snap, 'pick:p5');
  assert.equal(p5.status, 'shortage');
  assert.equal(p5.gap, 1);
  assert.ok(p5.unresolvedAssets.some(a => a.tag === 'T3')); // 无法定位单独列示

  // 补货任务：a7 依赖受阻货道 → 等待；R 独立缺货 → 可立即办理
  const rtA7 = snap.restockTasks.find(r => r.lot === 'A-4');
  assert.ok(rtA7);
  assert.equal(rtA7.readiness, 'waiting-coverage');
  assert.equal(rtA7.tray, 'tray-1');
  const rtR = snap.restockTasks.find(r => r.sku === 'R');
  assert.ok(rtR);
  assert.equal(rtR.readiness, 'actionable');
});

test('托盘无归属视图：tray-2 恰好有 1 个未落实包装 T1，tray-1 保护 p4 承诺', async () => {
  const store = await seededStore();
  const snap = store.snapshot();
  const t2 = snap.trayUnattributed.find(t => t.tray === 'tray-2');
  assert.equal(t2.count, 1);
  assert.deepEqual(t2.tags.map(t => t.tag), ['T1']);
  assert.ok(t2.tags[0].reasons.some(r => r.includes('p4')));
  assert.ok(t2.tags[0].reasons.some(r => r.includes('暂收箱申报')));

  const view1 = snap.trayViews.find(t => t.tray === 'tray-1');
  assert.ok(view1.protectedCommits.some(p => p.taskId === 'p4' && p.tag === 'T1'));
  assert.equal(view1.confirmedEmpty, false); // 尚未清点 tray-1
  assert.equal(view1.coverageLost, true);     // z1 窗口2 good:false

  const view3 = snap.trayViews.find(t => t.tray === 'tray-3');
  assert.equal(view3.confirmedEmpty, true);  // 盘点清单为空
  assert.equal(view3.unattributedCount, 0);
});

test('原占用标签被近邻读头重复上报，不转派、不新增待拣', async () => {
  const store = await seededStore();
  const before = store.snapshot();
  const rtCountBefore = store.db.restockTasks.size;
  // 窗口 6：z2（相邻共享区）再次报 T1
  store.ingestPacket('observations', { window: 6, zone: 'z2', tags: ['T1'] }, { source: 'test' });
  const snap = store.snapshot();

  assert.equal(store.db.occupations.get('T1').taskId, 'p4');
  assert.equal(store.db.occupations.get('T1').state, 'active');
  const a7 = evalByKey(snap, 'order:a7:a7');
  assert.equal(a7.status, 'blocked');
  assert.deepEqual(a7.plan, []);
  assert.equal(store.db.restockTasks.size, rtCountBefore); // 一条读数不生成新补货
  // 读数留痕但只作为冲突证据
  const t1 = snap.packages.find(p => p.tag === 'T1');
  assert.ok(t1.evidence.some(e => e.window === 6 && e.zone === 'z2'));
  assert.ok(t1.conflicts.some(c => c.type === 'turnover-ambiguity'));
  assert.equal(before.seq < snap.seq, true);
});

test('拣货确认必须明确对应实物包装；错标签被拒绝且占用不解除', async () => {
  const store = await seededStore();
  assert.throws(() => store.confirmPick('p4', { tag: 'T2' }), /不属于任务 p4/);
  assert.equal(store.db.occupations.get('T1').state, 'active');
  assert.equal(store.db.tasks.get('p4').status, 'in-hand');

  // 没有扫描凭证的确认被拒绝（a8 的 T2 是分配占用，尚无手持扫描）
  assert.throws(() => store.confirmPick('pick-task:a8:a8', { tag: 'T2' }), /现场扫描凭证/);
  assert.equal(store.db.occupations.get('T2').state, 'active');

  // 携带现场扫描后确认成功
  const res = store.confirmPick('pick-task:a8:a8', { tag: 'T2', device: 'g8', scan: { id: 'scan-t2', offline: true } });
  assert.equal(res.task.task.status, 'done');
  assert.equal(store.db.occupations.get('T2').state, 'confirmed');
  assert.ok(store.db.vouchers.has(res.confirmation.voucherId));
  assert.ok(store.db.fulfillments.some(f => f.tag === 'T2' && f.orderId === 'a8'));
});

test('p4 凭原始扫描确认出库后，重复上报的 T1 不重新算作待拣，原凭证仍可查', async () => {
  const store = await seededStore();
  // 原始手持凭证 scan-5 与仓口交接 reserve-3 都在
  assert.ok(store.db.vouchers.get('proof:scan-5'));
  const res = store.confirmPick('p4', { tag: 'T1', proofId: 'scan-5', device: 'g1' });
  assert.equal(res.task.task.status, 'done');
  const voucher = store.db.vouchers.get(res.confirmation.voucherId);
  assert.equal(voucher.kind, 'pick-confirmed-outbound');
  assert.equal(voucher.tag, 'T1');

  // 之后读头重复上报 T1（含 HTTP 来件常见的重复投递指纹）
  store.ingestPacket('observations', { window: 7, zone: 'z2', tags: ['T1'] }, { source: 'test' });
  const snap = store.snapshot();
  const t1 = snap.packages.find(p => p.tag === 'T1');
  assert.equal(t1.ownership.state, 'outbound');
  const activeT1 = [...store.db.occupations.values()].filter(o => o.tag === 'T1' && o.state === 'active');
  assert.equal(activeT1.length, 0);
  // 没有任何需求因 T1 变为可兑现
  for (const e of snap.evaluations) assert.ok(!e.plan.some(p => p.tag === 'T1'));
  // 原始凭证与确认凭证都在
  const t1Vouchers = [...store.db.vouchers.values()].filter(v => v.tag === 'T1');
  assert.ok(t1Vouchers.some(v => v.id === 'proof:scan-5' && v.device === 'g1'));
  assert.ok(t1Vouchers.some(v => v.kind === 'pick-confirmed-outbound'));
  // 退回回执 put2 与出库凭证指向同一包装：方向冲突留痕，但不产生可用库存
  assert.ok(t1.conflicts.some(c => c.type === 'outbound-vs-inbound' || c.type === 'turnover-ambiguity'));
});

test('短暂空窗（健康读区空读数）不释放任务、不生成补货', async () => {
  const store = await seededStore();
  const rtCount = store.db.restockTasks.size;
  store.ingestPacket('readHealth', { window: 9, zone: 'z3', good: true }, { source: 'test' });
  store.ingestPacket('observations', { window: 9, zone: 'z3', tags: [] }, { source: 'test' });
  assert.equal(store.db.occupations.get('T1').state, 'active');
  assert.equal(store.db.occupations.get('T2').state, 'active');
  assert.equal(store.db.restockTasks.size, rtCount);
  const p4 = store.db.tasks.get('p4');
  assert.notEqual(p4.status, 'done');
});

test('覆盖恢复但未清点时受阻补货仍等待；限定清点后放行，且不撤销承诺拣货', async () => {
  const store = await seededStore();
  // 先在覆盖失效状态下开启限定清点，清点前视图必须呈现失覆盖与受保护承诺。
  const session = store.startCountSession({ id: 'cnt-t1', trays: ['tray-1'], operator: 'checker-1' });
  assert.equal(session.before[0].coverageLost, true);
  assert.ok(session.before[0].coverageIncidents.some(i => i.zone === 'z1' && i.window === 2 && !i.recovered));
  assert.ok(session.before[0].protectedCommits.some(p => p.taskId === 'p4'));
  assert.equal(session.before[0].confirmedEmpty, false);

  // 仅读头恢复健康、清点尚未提交：依赖该货道的补货仍处于等待。
  store.ingestPacket('readHealth', { window: 4, zone: 'z1', good: true }, { source: 'test' });
  let snap = store.snapshot();
  let rtA7 = snap.restockTasks.find(r => r.lot === 'A-4');
  assert.equal(rtA7.readiness, 'waiting-coverage');

  const submitted = store.submitCountSession('cnt-t1', {
    atWindow: 4, counts: [{ tray: 'tray-1', tags: [], operator: 'checker-1' }],
  });
  assert.equal(submitted.after[0].confirmedEmpty, true);
  assert.deepEqual(submitted.diff[0].newlyConfirmedEmpty, ['tray-1:all']);
  assert.ok(submitted.after[0].protectedCommits.some(p => p.taskId === 'p4' && p.tag === 'T1'));
  // 承诺的 p4/T1 占用没有被清点撤销
  assert.equal(store.db.occupations.get('T1').state, 'active');
  snap = store.snapshot();
  rtA7 = snap.restockTasks.find(r => r.lot === 'A-4');
  assert.equal(rtA7.readiness, 'actionable');
  assert.equal(rtA7.status, 'assigned');
});

test('暂收箱抵达/开箱/逐件扫描分离，完成件立即服务积欠订单；冲突扫描不制造可用库存', async () => {
  const store = await seededStore();
  store.registerTag({ tag: 'T4', sku: 'R', grams: [140, 146], lot: 'R-3' });

  // R 独立缺货 p5 先得到逐件扫描的新包装
  const tote = store.createTote({ id: 'tote-r1', tray: 'tray-3', declaredTags: ['T4'], operator: 'restocker-1' });
  assert.equal(tote.opened, false);
  assert.equal(tote.pieces[0].inspected, false);
  store.openTote('tote-r1');
  const inspected = store.inspectTote('tote-r1', { tag: 'T4', device: 'scanner-r' });
  const piece = inspected.pieces.find(p => p.tag === 'T4');
  assert.equal(piece.inspected, true);
  // 扫描确认后立即被积欠需求占用：位置仍有逐件证明，归属变为 p5
  assert.equal(piece.locationStatus, 'occupied');
  assert.equal(piece.occupiedBy, 'p5');
  const t4Dossier = store.snapshot().packages.find(p => p.tag === 'T4');
  assert.equal(t4Dossier.location.tray, 'tray-3');
  assert.equal(t4Dossier.location.grade, 'scan-inspect');

  // 立即分配给积欠的 p5
  const p5View = store.getTaskView('p5');
  assert.ok(p5View.occupations.some(o => o.tag === 'T4' && o.state === 'active'));
  assert.equal(store.db.occupations.get('T4').demandKey, 'pick:p5');

  // 对已被 p4 占用且有出库凭证背景的 T1 做移入扫描：记录冲突，不改派、不增加可用
  const conflictTote = store.createTote({ id: 'tote-qx', tray: 'tray-2', declaredTags: ['T1'] });
  store.openTote('tote-qx');
  const ct = store.inspectTote('tote-qx', { tag: 'T1' });
  const t1Piece = ct.pieces.find(p => p.tag === 'T1');
  assert.ok(t1Piece.conflict.length > 0 || t1Piece.locationStatus === 'ambiguous');
  assert.equal(store.db.occupations.get('T1').taskId, 'p4');
  assert.equal(store.db.occupations.get('T1').state, 'active');
  const snap = store.snapshot();
  const a7 = evalByKey(snap, 'order:a7:a7');
  assert.deepEqual(a7.plan, []);
});

test('不确定组之外的健康货道可以接收新订单并由扫描入库立即兑现', async () => {
  const store = await seededStore();
  store.registerTag({ tag: 'T9', sku: 'M', grams: [10, 12], lot: 'M-1' });
  store.createTote({ id: 'tote-m', tray: 'tray-3', declaredTags: ['T9'] });
  store.inspectTote('tote-m', { tag: 'T9' });

  const order = store.receiveOrder({ id: 'ord-m1', lines: [{ sku: 'M', qty: 1, mode: 'same-sku', tray: 'tray-3' }] });
  const line = order.evaluations[0];
  assert.equal(line.status, 'fulfillable');
  assert.equal(line.selfAllocated, 1); // 下单协调时已把 T9 分配给该需求
  assert.deepEqual(line.plan, []);
  assert.equal(store.db.occupations.get('T9').demandKey, 'order:ord-m1:ord-m1-L1');
  assert.equal(store.db.occupations.get('T9').taskId, 'pick-task:ord-m1:ord-m1-L1');
});

test('借库：有实物证明的余量可先申请并软持有；无证明时走盘点核验', async () => {
  const store = await seededStore();
  store.registerTag({ tag: 'T9', sku: 'M', grams: [10, 12], lot: 'M-1' });
  store.createTote({ id: 'tote-m2', tray: 'tray-3', declaredTags: ['T9'] });
  store.inspectTote('tote-m2', { tag: 'T9' });

  const borrow = store.createBorrow({ id: 'brw-1', fromTray: 'tray-3', toTray: 'tray-1', sku: 'M', applicant: 'shift-lead' });
  assert.equal(borrow.status, 'proven-held');
  assert.equal(borrow.tag, 'T9');
  assert.equal(store.db.occupations.get('T9').state, 'active');
  // 同一余量不能再被订单分配
  const order = store.receiveOrder({ id: 'ord-m2', lines: [{ sku: 'M', qty: 1 }] });
  assert.equal(order.evaluations[0].status, 'blocked');
  assert.deepEqual(order.evaluations[0].plan, []);

  // 未证明移到目标货道前不能核验
  assert.throws(() => store.verifyBorrow('brw-1', {}), /尚未证明/);
  const verified = store.verifyBorrow('brw-1', { verifiedAtTray: 'tray-1', operator: 'checker-1' });
  assert.equal(verified.status, 'moved-verified');

  // 无实物证明的借库申请进入 waiting-count
  const pending = store.createBorrow({ id: 'brw-2', fromTray: 'tray-2', toTray: 'tray-3', sku: 'Q', basis: 'count-pending' });
  assert.equal(pending.status, 'waiting-count');
});

test('无法定位的包装不被补进缺货数量：R 缺口按需求计 1，T3 单列未决资产', async () => {
  const store = await seededStore();
  const snap = store.snapshot();
  const rtR = snap.restockTasks.find(r => r.sku === 'R');
  assert.equal(rtR.qty, 1); // p5 需求 1，而不是把 T3 当作“丢失”再加 1
  const p5 = evalByKey(snap, 'pick:p5');
  assert.equal(p5.gap, 1);
  assert.equal(p5.unresolvedAssets.filter(a => a.tag === 'T3').length, 1);
});

test('HTTP 来件指纹去重：同一记录重复投递只生效一次', async () => {
  const store = new Store();
  store.loadSeed(input);
  const rec = { window: 20, zone: 'z4', tags: ['T3'] };
  const first = store.ingestPacket('observations', rec, { source: 'http' });
  assert.equal(first.duplicate, false);
  const second = store.ingestPacket('observations', rec, { source: 'http' });
  assert.equal(second.duplicate, true);
  const z4reads = store.db.observations.filter(o => o.zone === 'z4' && o.window === 20);
  assert.equal(z4reads.length, 1);
  assert.throws(() => store.ingestPacket('nope-stream', {}), /未公布的数据流/);
});
