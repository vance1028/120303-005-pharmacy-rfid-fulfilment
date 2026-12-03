// 内存仓储 + 命令处理。所有现场来件与业务命令都进入同一审计日志，
// 派生视图由 src/domain.mjs 纯函数现算，保证规则集中、可测。

import {
  buildPackageDossiers, buildSnapshot, buildCountView, evaluateAll, planLine,
  recordFingerprint, membershipTrays,
} from './domain.mjs';

let idCounter = 0;
export function nextId(prefix) {
  idCounter += 1;
  return `${prefix}-${Date.now().toString(36)}-${idCounter}`;
}

const FIELD_STREAMS = new Set([
  'shelves', 'tags', 'observations', 'readHealth', 'picks', 'proofs',
  'moves', 'counts', 'intake', 'crossAisle', 'productLots', 'need', 'mixedTote',
]);

export class Store {
  constructor() {
    this.db = this.#emptyDb();
    this.fingerprints = new Set();
    this.listeners = new Set();
    this.batchDepth = 0;
  }

  // 批量装载期间只记录来件，不逐件协调；批次结束后统一协调一次。
  batch(fn) {
    this.batchDepth += 1;
    try {
      return fn();
    } finally {
      this.batchDepth -= 1;
      if (this.batchDepth === 0) this.reconcile({ reason: 'batch-complete' });
    }
  }

  #emptyDb() {
    return {
      seq: 0,
      createdAt: new Date().toISOString(),
      shelves: [],
      trayZonesStatic: new Map(),
      zoneTraysStatic: new Map(),
      tags: new Map(),
      productLots: new Map(),
      observations: [],   // {seq,window,zone,tags} 或 {seq,window,tray,grams}
      weights: [],
      health: new Map(),
      layoutChanges: [],
      pickDefs: new Map(),
      proofs: new Map(),
      moves: new Map(),
      counts: [],
      intake: new Map(),
      needs: new Map(),
      toteEvents: [],
      orders: new Map(),
      tasks: new Map(),
      occupations: new Map(), // tag -> 当前占用/出库记录
      occupationHistory: [],
      vouchers: new Map(),
      fulfillments: [],
      restockTasks: new Map(),
      countSessions: new Map(),
      borrows: new Map(),
      peers: new Map(),
      audit: [],
    };
  }

  onEvent(fn) { this.listeners.add(fn); return () => this.listeners.delete(fn); }
  emit(event) { for (const fn of this.listeners) try { fn(event); } catch { /* 监听器失败不影响主流程 */ } }

  audit(kind, detail) {
    const entry = { seq: ++this.db.seq, at: new Date().toISOString(), kind, ...detail };
    this.db.audit.push(entry);
    if (this.db.audit.length > 2000) this.db.audit.splice(0, this.db.audit.length - 2000);
    this.emit(entry);
    return entry;
  }

  // ---- 资料装载与来件摄入 ----------------------------------------------

  loadSeed(input, { source = 'inputs.json' } = {}) {
    for (const shelf of input.shelves ?? []) {
      this.db.shelves.push(shelf);
      this.db.trayZonesStatic.set(shelf.tray, [...shelf.zones]);
      for (const z of shelf.zones) {
        if (!this.db.zoneTraysStatic.has(z)) this.db.zoneTraysStatic.set(z, []);
        this.db.zoneTraysStatic.get(z).push(shelf.tray);
      }
    }
    for (const tag of input.tags ?? []) this.#upsertTag(tag, { seed: true });
    for (const lot of input.productLots ?? []) {
      this.db.productLots.set(lot.tag, lot.lot);
      const t = this.db.tags.get(lot.tag);
      if (t) t.lot = lot.lot;
    }
    // 按文件顺序摄入各数据流；顺序即现场到达顺序。批量结束后统一协调，
    // 避免中间态（如盘点尚未到达）产生错误的缺货/受阻结论。
    this.batch(() => {
      for (const stream of ['observations', 'readHealth', 'crossAisle', 'picks', 'proofs',
        'moves', 'counts', 'intake', 'need', 'mixedTote']) {
        for (const record of input[stream] ?? []) this.ingestPacket(stream, record, { source: `seed:${source}` });
      }
    });
    this.audit('seed.loaded', { source, streams: Object.keys(input).length });
    this.reconcile({ reason: 'seed-loaded' });
    return this.snapshot();
  }

  // HTTP /packets 与 TCP 轮询共用入口。相同记录指纹重复投递直接忽略（至少一次投递幂等）。
  ingestPacket(stream, record, meta = {}) {
    if (!FIELD_STREAMS.has(stream)) {
      const err = new Error(`未公布的数据流：${stream}`);
      err.status = 400; err.code = 'unknown-stream';
      throw err;
    }
    if (!record || typeof record !== 'object' || Array.isArray(record)) {
      const err = new Error('记录须为对象'); err.status = 400; err.code = 'invalid-record'; throw err;
    }
    const fp = recordFingerprint(stream, record);
    if (this.fingerprints.has(fp)) return { duplicate: true, fingerprint: fp };
    this.fingerprints.add(fp);
    const seq = ++this.db.seq;
    const ctx = { seq, source: meta.source ?? 'packet', offset: meta.offset ?? null, receivedAt: new Date().toISOString() };
    this.audit('field.ingest', { stream, record, source: ctx.source, offset: ctx.offset, seq });
    this.#applyStream(stream, record, ctx);
    if (this.batchDepth === 0) this.reconcile({ reason: `ingest:${stream}` });
    return { duplicate: false, fingerprint: fp, seq };
  }

  #applyStream(stream, r, ctx) {
    switch (stream) {
      case 'tags': this.#upsertTag(r); break;
      case 'observations':
        if (Array.isArray(r.tags)) {
          this.db.observations.push({ seq: ctx.seq, window: r.window, zone: r.zone, tags: [...r.tags], source: ctx.source });
        } else if (typeof r.grams === 'number' && r.tray) {
          this.db.weights.push({ seq: ctx.seq, window: r.window, tray: r.tray, grams: r.grams, source: ctx.source });
        }
        break;
      case 'readHealth':
        this.db.health.set(`${r.window}|${r.zone}`, { window: r.window, zone: r.zone, good: !!r.good, seq: ctx.seq });
        break;
      case 'crossAisle':
        if (!this.db.layoutChanges.some(g => g.id === r.id)) this.db.layoutChanges.push({ ...r });
        break;
      case 'picks':
        this.db.pickDefs.set(r.id, { ...r });
        if (!this.db.tasks.has(r.id)) {
          this.db.tasks.set(r.id, { id: r.id, source: 'pick-def', sku: r.sku, qty: r.qty ?? 1, tray: r.tray ?? null,
            status: 'open', device: r.device ?? null, proofIds: [], createdAtSeq: ctx.seq });
        }
        break;
      case 'proofs': this.#applyProof(r, ctx); break;
      case 'moves':
        if (!this.db.moves.has(r.id)) this.db.moves.set(r.id, { ...r, seq: ctx.seq });
        break;
      case 'counts':
        this.db.counts.push({ atWindow: r.atWindow, tray: r.tray, operator: r.operator, tags: [...(r.tags ?? [])], seq: ctx.seq });
        break;
      case 'intake': this.#applyIntake(r, ctx); break;
      case 'need':
        if (!this.db.needs.has(r.id)) {
          this.db.needs.set(r.id, { ...r });
          this.#upsertOrder({
            id: r.id, source: 'seed-need', createdAtSeq: ctx.seq,
            lines: [{ id: r.id, sku: r.sku, qty: r.qty ?? 1, mode: r.mode ?? 'same-sku', lot: r.lot ?? null, tray: r.tray ?? null }],
          });
        }
        break;
      case 'mixedTote':
        this.db.toteEvents.push({ seq: ctx.seq, ...r });
        break;
      case 'shelves':
        if (!this.db.shelves.some(s => s.tray === r.tray)) {
          this.db.shelves.push(r);
          this.db.trayZonesStatic.set(r.tray, [...r.zones]);
          for (const z of r.zones) {
            if (!this.db.zoneTraysStatic.has(z)) this.db.zoneTraysStatic.set(z, []);
            if (!this.db.zoneTraysStatic.get(z).includes(r.tray)) this.db.zoneTraysStatic.get(z).push(r.tray);
          }
        }
        break;
      case 'productLots':
        this.db.productLots.set(r.tag, r.lot);
        if (this.db.tags.has(r.tag)) this.db.tags.get(r.tag).lot = r.lot;
        break;
      default: break;
    }
  }

  #upsertTag(r, { seed = false } = {}) {
    const existing = this.db.tags.get(r.tag);
    if (existing) {
      Object.assign(existing, { sku: r.sku ?? existing.sku, grams: r.grams ?? existing.grams, lot: r.lot ?? existing.lot });
    } else {
      this.db.tags.set(r.tag, { tag: r.tag, sku: r.sku ?? null, grams: r.grams ?? null, lot: r.lot ?? this.db.productLots.get(r.tag) ?? null });
    }
    if (!seed && r.lot) this.db.productLots.set(r.tag, r.lot);
  }

  #applyProof(r, ctx) {
    if (this.db.proofs.has(r.id)) return;
    this.db.proofs.set(r.id, { ...r, seq: ctx.seq });
    // 手持实物扫描即形成不可删改的出库/作业凭证。
    this.db.vouchers.set(`proof:${r.id}`, {
      id: `proof:${r.id}`, kind: 'handheld-scan', proofId: r.id, pick: r.pick, tag: r.tag,
      device: r.device ?? null, offline: !!r.offline, atWindow: r.atWindow ?? null,
      recordedAt: new Date().toISOString(), immutable: true,
    });
    const task = this.db.tasks.get(r.pick) ?? { id: r.pick, source: 'field-proof', sku: null, qty: 1, tray: null, status: 'in-hand', proofIds: [], createdAtSeq: ctx.seq };
    task.proofIds = [...new Set([...(task.proofIds ?? []), r.id])];
    if (task.status === 'open' || task.status === 'allocated') task.status = 'in-hand';
    this.db.tasks.set(r.pick, task);
    // 按已核实标签建立/延续占用；一条邻区读数不会改派它（占用键绑定原任务）。
    // 若该标签已被预分配占用（如同需求的自动分配），用手持凭证补全身份而不是另建占用。
    const existingOcc = this.db.occupations.get(r.tag);
    if (existingOcc && existingOcc.state === 'active') {
      existingOcc.evidence = [...new Set([...(existingOcc.evidence ?? []), r.id])];
      if (!existingOcc.proofId) {
        existingOcc.proofId = r.id;
        existingOcc.device = r.device ?? existingOcc.device ?? null;
        existingOcc.offline = !!r.offline;
        existingOcc.sinceWindow = r.atWindow ?? existingOcc.sinceWindow ?? null;
        existingOcc.basis = 'handheld-proof';
      }
    } else {
      this.#occupy(r.tag, {
        taskId: r.pick, demandKey: `pick:${r.pick}`, proofId: r.id, device: r.device ?? null,
        offline: !!r.offline, sinceWindow: r.atWindow ?? null, basis: 'handheld-proof',
      });
    }
  }

  #applyIntake(r, ctx) {
    this.db.intake.set(r.id, { ...r, seq: ctx.seq });
    if (r.pick && r.tag) {
      this.db.vouchers.set(`intake:${r.id}`, {
        id: `intake:${r.id}`, kind: 'intake-handoff', intakeId: r.id, pick: r.pick, tag: r.tag,
        device: r.device ?? null, tray: r.tray ?? null, atWindow: r.atWindow ?? null,
        recordedAt: new Date().toISOString(), immutable: true,
      });
      const occ = this.db.occupations.get(r.tag);
      if (occ && occ.state === 'active' && occ.taskId === r.pick && !occ.intakeId) occ.intakeId = r.id;
    }
    if (r.move) {
      this.db.vouchers.set(`intake:${r.id}`, {
        id: `intake:${r.id}`, kind: 'shelving-handoff', intakeId: r.id, move: r.move, tag: r.tag ?? null,
        tray: r.tray ?? null, atWindow: r.atWindow ?? null, recordedAt: new Date().toISOString(), immutable: true,
      });
    }
  }

  #occupy(tag, fields) {
    const existing = this.db.occupations.get(tag);
    if (existing && existing.state === 'active') {
      // 同一包装已有活跃占用：不覆盖、不改派，只补充证据。
      existing.evidence = [...new Set([...(existing.evidence ?? []), fields.proofId || fields.basis].filter(Boolean))];
      return existing;
    }
    const occ = { tag, state: 'active', since: new Date().toISOString(), ...fields };
    this.db.occupations.set(tag, occ);
    this.db.occupationHistory.push({ ...occ });
    return occ;
  }

  // ---- 业务命令：新拣货单 -----------------------------------------------

  #upsertOrder({ id, source = 'api', customer = null, batch = null, lines }) {
    if (this.db.orders.has(id)) return this.db.orders.get(id);
    const order = { id, source, receivedAt: new Date().toISOString(), customer, batch,
      lines: lines.map((l, i) => ({ id: l.id || `${id}-L${i + 1}`, sku: l.sku, qty: l.qty ?? 1,
        mode: l.mode ?? 'same-sku', lot: l.lot ?? null, tray: l.tray ?? null })) };
    this.db.orders.set(id, order);
    return order;
  }

  receiveOrder(body) {
    const input = this.#normalizeOrderBody(body);
    const id = body.id && typeof body.id === 'string' ? body.id : nextId('ord');
    if (this.db.orders.has(id)) {
      const err = new Error(`拣货单已存在：${id}`); err.status = 409; err.code = 'order-exists'; throw err;
    }
    const order = this.#upsertOrder({ id, source: body.source ?? 'api', customer: body.customer ?? null,
      batch: body.batch ?? null, lines: input.lines });
    this.audit('order.received', { orderId: id, lines: order.lines });
    this.reconcile({ reason: 'order-received' });
    return this.getOrderView(id);
  }

  #normalizeOrderBody(body) {
    if (!body || typeof body !== 'object') throw badRequest('请求体须为对象');
    const rawLines = Array.isArray(body.lines) ? body.lines : [body];
    if (!rawLines.length) throw badRequest('至少需要一条需求行');
    const lines = rawLines.map((l, i) => {
      if (!l || typeof l !== 'object' || typeof l.sku !== 'string') throw badRequest(`第 ${i + 1} 行缺少 sku`);
      const qty = Number.isInteger(l.qty) && l.qty > 0 ? l.qty : 1;
      const mode = l.mode === 'fixed-lot' ? 'fixed-lot' : 'same-sku';
      if (mode === 'fixed-lot' && typeof l.lot !== 'string') throw badRequest(`固定批号行 ${l.id ?? i + 1} 缺少 lot`);
      return { id: l.id ?? null, sku: l.sku, qty, mode, lot: mode === 'fixed-lot' ? l.lot : (l.lot ?? null), tray: l.tray ?? null };
    });
    return { lines };
  }

  evaluateBody(body) {
    // 纯试算，不落状态。
    const { lines } = this.#normalizeOrderBody(body);
    const orderLike = { id: 'dry-run', lines };
    const dossiers = buildPackageDossiers(this.db);
    return lines.map((line, i) => {
      const demandKey = `dry:${i}`;
      return planLine(this.db, dossiers, line, demandKey);
    });
  }

  getOrderView(id) {
    const order = this.db.orders.get(id);
    if (!order) throw notFound(`拣货单不存在：${id}`);
    const dossiers = buildPackageDossiers(this.db);
    return { order, evaluations: order.lines.map(line =>
      planLine(this.db, dossiers, line, `order:${order.id}:${line.id}`)) };
  }

  // ---- 手持机：接单、扫描、确认 ------------------------------------------

  claimTask(taskId, { device, by, offline = true } = {}) {
    const task = this.db.tasks.get(taskId);
    if (!task) throw notFound(`拣货任务不存在：${taskId}`);
    if (task.status === 'done') {
      const err = new Error('任务已完成'); err.status = 409; err.code = 'task-done'; throw err;
    }
    task.claimedBy = by ?? device ?? task.claimedBy ?? null;
    task.claimedDevice = device ?? task.claimedDevice ?? null;
    task.claimedAt = new Date().toISOString();
    if (task.status === 'open' || task.status === 'allocated') task.status = 'claimed';
    this.audit('pick.claimed', { taskId, device, by, offline });
    return this.offlineBundle(taskId);
  }

  // 离线手持机按已占用标签下载作业包：只包含有身份的标签与证据，不是估计表。
  offlineBundle(taskId) {
    const task = this.db.tasks.get(taskId);
    if (!task) throw notFound(`拣货任务不存在：${taskId}`);
    const dossiers = buildPackageDossiers(this.db);
    const tags = [...this.db.occupations.values()]
      .filter(o => o.taskId === taskId && o.state === 'active')
      .map(o => {
        const d = dossiers.get(o.tag);
        const strongest = d?.assertions.find(a => ['independent-read', 'scan-inspect', 'count-authoritative'].includes(a.grade) && a.tray) ?? null;
        return { tag: o.tag, sku: d?.sku ?? task.sku, lot: d?.lot ?? null, device: o.device ?? task.claimedDevice ?? null,
          location: d?.location ?? null, verifiedAtTray: strongest?.tray ?? null,
          evidence: d?.assertions.filter(a => a.grade === 'independent-read' || a.grade === 'count-authoritative' || a.grade === 'scan-inspect').map(a => ({ window: a.window, tray: a.tray, zone: a.zone, detail: a.detail })) ?? [] };
      });
    return {
      taskId: task.id, sku: task.sku, qty: task.qty, status: task.status,
      device: task.claimedDevice ?? null, offline: true,
      instructions: '按已占用的实物封签拣货；现场扫描与确认以标签身份为准，邻区读数不得改派。',
      occupiedTags: tags,
      downloadableAt: new Date().toISOString(),
    };
  }

  postScan(body) {
    if (!body || typeof body !== 'object') throw badRequest('扫描记录须为对象');
    const { id, pick, tag, device, offline = true, atWindow } = body;
    if (typeof pick !== 'string' || typeof tag !== 'string') throw badRequest('扫描须包含 pick 与 tag');
    const rec = { id: typeof id === 'string' ? id : nextId('scan'), pick, tag, device: device ?? null, offline, atWindow: atWindow ?? null };
    this.ingestPacket('proofs', rec, { source: 'api:handheld' });
    return { ok: true, proof: this.db.proofs.get(rec.id) };
  }

  // 拣货确认：只有明确知道拿走哪个实物包装（标签属于本任务的活跃占用且有扫描凭证）才解除占用。
  confirmPick(taskId, body) {
    const task = this.db.tasks.get(taskId);
    if (!task) throw notFound(`拣货任务不存在：${taskId}`);
    if (task.status === 'done') {
      const err = new Error('该拣货任务已确认完成'); err.status = 409; err.code = 'task-done'; throw err;
    }
    const tag = body?.tag;
    if (typeof tag !== 'string') throw badRequest('确认须指定实物包装 tag');
    const occ = this.db.occupations.get(tag);
    if (!occ || occ.state !== 'active' || occ.taskId !== taskId) {
      const err = new Error(`标签 ${tag} 不属于任务 ${taskId} 的已占用包装，拒绝确认`);
      err.status = 409; err.code = 'tag-not-occupied-for-task'; throw err;
    }
    // 关联现场扫描凭证：显式 proofId，或请求内携带 scan，或该占用已有手持扫描。
    let proofId = body.proofId ?? occ.proofId ?? null;
    if (body.scan && (!proofId || !this.db.proofs.has(proofId))) {
      const scanRec = { id: body.scan.id ?? nextId('scan'), pick: taskId, tag,
        device: body.device ?? body.scan.device ?? occ.device ?? null,
        offline: body.scan.offline ?? true, atWindow: body.scan.atWindow ?? body.atWindow ?? null };
      this.ingestPacket('proofs', scanRec, { source: 'api:confirm-scan' });
      proofId = scanRec.id;
    }
    const proof = proofId ? this.db.proofs.get(proofId) : null;
    if (!proof && !body.allowWithoutScan) {
      const err = new Error('缺少该实物包装的现场扫描凭证，不能确认出库');
      err.status = 409; err.code = 'missing-scan-proof'; throw err;
    }
    if (proof && proof.tag !== tag && proof.pick !== taskId) {
      const err = new Error('扫描凭证与确认的标签/任务不一致'); err.status = 409; err.code = 'scan-mismatch'; throw err;
    }

    const confirmId = nextId('cfm');
    const voucherId = `voucher:${confirmId}`;
    const confirmedAtWindow = body.atWindow ?? proof?.atWindow ?? null;
    occ.state = 'confirmed';
    occ.confirmedAt = new Date().toISOString();
    occ.confirmedAtWindow = confirmedAtWindow;
    occ.voucherId = voucherId;
    occ.confirmedBy = body.device ?? proof?.device ?? null;
    this.db.occupationHistory.push({ ...occ });
    this.db.vouchers.set(voucherId, { id: voucherId, kind: 'pick-confirmed-outbound', confirmId,
      taskId, tag, device: occ.confirmedBy, proofId, atWindow: confirmedAtWindow,
      recordedAt: new Date().toISOString(), immutable: true });
    const fulfillment = { id: `ful-${confirmId}`, taskId, orderId: occ.orderId ?? null, lineId: occ.lineId ?? null,
      tag, sku: task.sku, lot: this.db.tags.get(tag)?.lot ?? this.db.productLots.get(tag) ?? null,
      voucherId, proofId, at: new Date().toISOString(), atWindow: confirmedAtWindow };
    this.db.fulfillments.push(fulfillment);
    this.audit('pick.confirmed', { taskId, tag, proofId, voucherId });

    // 任务内所有占用标签都确认后才完成任务；多件任务逐件确认。
    const remaining = [...this.db.occupations.values()].some(o => o.taskId === taskId && o.state === 'active');
    if (!remaining) {
      task.status = 'done';
      task.completedAt = new Date().toISOString();
      this.audit('task.completed', { taskId });
    } else {
      task.status = 'in-hand';
    }
    this.reconcile({ reason: 'pick-confirmed' });
    return { ok: true, confirmation: { taskId, tag, voucherId, fulfillment }, task: this.getTaskView(taskId) };
  }

  getTaskView(taskId) {
    const task = this.db.tasks.get(taskId);
    if (!task) throw notFound(`拣货任务不存在：${taskId}`);
    const dossiers = buildPackageDossiers(this.db);
    return {
      task,
      occupations: [...this.db.occupations.values()].filter(o => o.taskId === taskId),
      proofs: task.proofIds.map(id => this.db.proofs.get(id)).filter(Boolean),
      bundle: task.status === 'done' ? null : this.offlineBundle(taskId),
    };
  }

  // ---- 补货：任务、回执、暂收分拣箱 --------------------------------------

  registerTag(body) {
    if (!body || typeof body.tag !== 'string' || typeof body.sku !== 'string') throw badRequest('登记标签须包含 tag 与 sku');
    this.ingestPacket('tags', { tag: body.tag, sku: body.sku, grams: body.grams ?? null, lot: body.lot ?? null }, { source: 'api:tag' });
    return { ok: true, tag: this.db.tags.get(body.tag) };
  }

  createRestockTask(body) {
    const sku = body?.sku;
    if (typeof sku !== 'string') throw badRequest('补货任务须包含 sku');
    const id = body.id && typeof body.id === 'string' ? body.id : nextId('rt');
    if (this.db.restockTasks.has(id)) { const e = new Error(`补货任务已存在：${id}`); e.status = 409; throw e; }
    const task = {
      id, _matchKey: `${sku}|${body.lot ?? null}|${body.tray ?? null}`,
      sku, lot: body.lot ?? null, qty: Number.isInteger(body.qty) && body.qty > 0 ? body.qty : 1,
      tray: body.tray ?? null, reason: body.reason ?? 'manual', demandKeys: [],
      status: 'assigned', readiness: 'actionable', holdReason: null,
      assignee: body.assignee ?? 'restocker', createdAt: new Date().toISOString(), allocations: [],
    };
    this.db.restockTasks.set(id, task);
    this.audit('restock.assigned', { restockTaskId: id, sku, qty: task.qty, tray: task.tray, reason: task.reason });
    this.reconcile({ reason: 'restock-created' });
    return task;
  }

  assignRestock(id, { assignee } = {}) {
    const rt = this.db.restockTasks.get(id);
    if (!rt) throw notFound(`补货任务不存在：${id}`);
    rt.assignee = assignee ?? rt.assignee;
    rt.status = rt.status === 'waiting-coverage' ? rt.status : 'assigned';
    this.audit('restock.assigned-to', { restockTaskId: id, assignee: rt.assignee });
    return rt;
  }

  addMove(body) {
    if (!body || typeof body.tag !== 'string' || !['delivery', 'return'].includes(body.kind)) {
      throw badRequest('补货回执须包含 tag 且 kind 为 delivery/return');
    }
    const rec = { id: body.id ?? nextId('move'), tag: body.tag, kind: body.kind, tray: body.tray ?? null,
      atWindow: body.atWindow ?? null };
    this.ingestPacket('moves', rec, { source: 'api:move' });
    return { ok: true, move: this.db.moves.get(rec.id) };
  }

  // 补货员的可实办暂收入口：抵达登记（receive）→ 开箱（open）→ 逐件扫描（inspect）。
  createTote(body) {
    if (!body || typeof body.tray !== 'string') throw badRequest('暂收箱须指定 tray');
    const id = body.id && typeof body.id === 'string' ? body.id : nextId('tote');
    if (this.db.toteEvents.some(e => e.id === id && e.kind === 'receive')) {
      const e = new Error(`暂收箱已登记：${id}`); e.status = 409; throw e;
    }
    const rec = { id, kind: 'receive', tray: body.tray, declaredTags: [...(body.declaredTags ?? [])],
      restockTaskId: body.restockTaskId ?? null, operator: body.operator ?? 'restocker', atWindow: body.atWindow ?? null };
    this.ingestPacket('mixedTote', rec, { source: 'api:tote-receive' });
    return this.getToteView(id);
  }

  openTote(id, body = {}) {
    const tote = this.#requireTote(id);
    this.ingestPacket('mixedTote', { id, kind: 'open', tray: tote.tray, operator: body.operator ?? tote.operator ?? 'restocker',
      atWindow: body.atWindow ?? null }, { source: 'api:tote-open' });
    this.audit('tote.opened', { toteId: id });
    return this.getToteView(id);
  }

  inspectTote(id, body) {
    const tote = this.#requireTote(id);
    if (typeof body?.tag !== 'string') throw badRequest('逐件扫描须指定 tag');
    // 未开箱也允许扫描？业务上拆箱后逐件复核；这里记录但提示顺序。
    const rec = { id, kind: 'inspect-tag', tray: tote.tray, tag: body.tag,
      device: body.device ?? null, operator: body.operator ?? tote.operator ?? 'restocker', atWindow: body.atWindow ?? null };
    this.ingestPacket('mixedTote', rec, { source: 'api:tote-inspect' });
    this.audit('tote.inspected', { toteId: id, tag: body.tag, tray: tote.tray });
    // 逐件扫描后立即把该实物分配给该货道的积欠需求（冲突包装除外，见 reconcile）。
    this.reconcile({ reason: 'tote-inspect' });
    return this.getToteView(id);
  }

  #requireTote(id) {
    const exists = this.db.toteEvents.some(e => e.id === id && e.kind === 'receive');
    if (!exists) throw notFound(`暂收箱不存在：${id}`);
    return { id, tray: this.db.toteEvents.find(e => e.id === id && e.kind === 'receive').tray };
  }

  getToteView(id) {
    const totes = this.snapshot().totes;
    const tote = totes.find(t => t.id === id);
    if (!tote) throw notFound(`暂收箱不存在：${id}`);
    const dossiers = buildPackageDossiers(this.db);
    return {
      ...tote,
      pieces: tote.declaredTags.map(tag => {
        const d = dossiers.get(tag);
        const inspected = tote.inspections.some(i => i.tag === tag);
        const occ = this.db.occupations.get(tag);
        return { tag, sku: d?.sku ?? null, lot: d?.lot ?? null, inspected,
          locationStatus: d?.location.status ?? 'unregistered',
          ownership: d?.ownership.state ?? 'free',
          occupiedBy: occ?.state === 'active' ? occ.taskId : null,
          conflict: d?.conflicts ?? [] };
      }),
    };
  }

  // ---- 值班员现场清点 -----------------------------------------------------

  startCountSession(body) {
    const trayIds = [...new Set(body?.trays ?? (body?.tray ? [body.tray] : []))];
    if (!trayIds.length) throw badRequest('清点任务须限定至少一个货道 trays');
    for (const t of trayIds) if (!this.db.trayZonesStatic.has(t) && !this.db.shelves.some(s => s.tray === t)) {
      throw badRequest(`未知货道：${t}`);
    }
    const id = body.id && typeof body.id === 'string' ? body.id : nextId('count');
    const session = { id, operator: body.operator ?? 'duty-officer', reason: body.reason ?? 'coverage-check',
      trays: trayIds, status: 'open', startedAt: new Date().toISOString(), submittedAt: null, before: null, after: null, countRecords: [] };
    const dossiers = buildPackageDossiers(this.db);
    session.before = buildCountView(this.db, dossiers, trayIds);
    this.db.countSessions.set(id, session);
    this.audit('count.started', { sessionId: id, trays: trayIds, operator: session.operator });
    return session;
  }

  submitCountSession(id, body) {
    const session = this.db.countSessions.get(id);
    if (!session) throw notFound(`清点任务不存在：${id}`);
    if (session.status === 'submitted') { const e = new Error('清点任务已提交'); e.status = 409; throw e; }
    const rows = Array.isArray(body?.counts) ? body.counts : (body?.tray ? [body] : []);
    if (!rows.length) throw badRequest('提交内容须包含 counts 或 {tray,tags}');
    for (const row of rows) {
      if (!session.trays.includes(row.tray)) throw badRequest(`清点货道 ${row.tray} 不在限定范围 ${session.trays.join('/')}`);
      const rec = { atWindow: row.atWindow ?? body.atWindow ?? null, tray: row.tray,
        operator: row.operator ?? session.operator, tags: [...(row.tags ?? [])], sessionId: id };
      this.ingestPacket('counts', rec, { source: 'api:count-submit' });
      session.countRecords.push(rec);
    }
    session.status = 'submitted';
    session.submittedAt = new Date().toISOString();
    const dossiers = buildPackageDossiers(this.db);
    session.after = buildCountView(this.db, dossiers, session.trays);
    session.diff = diffCountView(session.before, session.after);
    this.audit('count.submitted', { sessionId: id, records: session.countRecords.length });
    this.reconcile({ reason: 'count-submitted' });
    return session;
  }

  // 直接提交一条清点记录（设备/盘点员来件入口）。
  submitCount(body) {
    if (!body || typeof body.tray !== 'string' || !Array.isArray(body.tags)) throw badRequest('清点记录须包含 tray 与 tags');
    this.ingestPacket('counts', { atWindow: body.atWindow ?? null, tray: body.tray, operator: body.operator ?? 'checker', tags: body.tags }, { source: 'api:count' });
    return { ok: true };
  }

  // ---- 借库 ---------------------------------------------------------------

  createBorrow(body) {
    if (!body || typeof body.fromTray !== 'string' || typeof body.toTray !== 'string') throw badRequest('借库申请须包含 fromTray 与 toTray');
    const fromTray = body.fromTray;
    const toTray = body.toTray;
    const id = body.id && typeof body.id === 'string' ? body.id : nextId('brw');
    const dossiers = buildPackageDossiers(this.db);
    let basis = body.basis === 'count-pending' ? 'count-pending' : 'proven-surplus';
    let proofTag = body.tag ?? null;
    let proof = null;
    if (basis === 'proven-surplus') {
      // 优先用指定标签；否则在源货道找有独立定位证明、未占用、与品种匹配的余量。
      let candidates = [...dossiers.values()].filter(d =>
        d.location.status === 'confirmed' && d.location.tray === fromTray &&
        d.ownership.state === 'free' &&
        (!body.sku || d.sku === body.sku) &&
        (!body.tag || d.tag === body.tag));
      candidates.sort((a, b) => (b.location.window ?? -1) - (a.location.window ?? -1));
      const pick = candidates[0];
      if (!pick) {
        const err = new Error('源货道没有具备实物定位证明的可用余量；可改为等待盘点员证明实际移库');
        err.status = 409; err.code = 'no-proven-surplus'; throw err;
      }
      proofTag = pick.tag;
      proof = { tag: pick.tag, sku: pick.sku, lot: pick.lot, tray: fromTray,
        grade: pick.location.grade, window: pick.location.window,
        evidence: pick.assertions.filter(a => ['independent-read', 'scan-inspect', 'count-authoritative'].includes(a.grade) && a.kind !== 'count-absent').map(a => a.detail) };
      // 为借库余量建立软持有，避免同时分配给别的订单。
      this.#occupy(proofTag, { taskId: `borrow:${id}`, demandKey: `borrow:${id}`, basis: 'borrow-hold',
        device: body.applicant ?? null, sinceWindow: null, tray: fromTray });
    }
    const borrow = { id, fromTray, toTray, sku: body.sku ?? null,
      tag: proofTag, qty: body.qty ?? 1, applicant: body.applicant ?? null, reason: body.reason ?? 'shift-borrow',
      basis, proof, status: basis === 'proven-surplus' ? 'proven-held' : 'waiting-count',
      createdAt: new Date().toISOString(), events: [] };
    this.db.borrows.set(id, borrow);
    this.audit('borrow.requested', { borrowId: id, fromTray, toTray, basis, tag: proofTag });
    this.reconcile({ reason: 'borrow-requested' });
    return borrow;
  }

  verifyBorrow(id, body = {}) {
    const b = this.db.borrows.get(id);
    if (!b) throw notFound(`借库单不存在：${id}`);
    // 盘点证明实际已移到目标货道（或显式核验）。
    const tag = body.tag ?? b.tag;
    const dossiers = buildPackageDossiers(this.db);
    const d = tag ? dossiers.get(tag) : null;
    const provenAtTo = body.verifiedAtTray === b.toTray ||
      (d && (d.location.tray === b.toTray && ['confirmed'].includes(d.location.status)));
    if (!provenAtTo) {
      const err = new Error(`盘点/扫描证据尚未证明 ${tag ?? '包装'} 已移到 ${b.toTray}`);
      err.status = 409; err.code = 'move-not-proven'; throw err;
    }
    b.status = 'moved-verified';
    b.verifiedAt = new Date().toISOString();
    b.verifiedBy = body.operator ?? null;
    b.events.push({ at: b.verifiedAt, kind: 'count-verified-move', tag });
    // 借库软持有转为正式占用保留（归属借库单），并补一条 move 证据。
    this.ingestPacket('moves', { id: nextId('mv'), tag, kind: 'delivery', tray: b.toTray, atWindow: body.atWindow ?? null }, { source: 'api:borrow-verify' });
    this.audit('borrow.verified', { borrowId: id, tag, toTray: b.toTray });
    return b;
  }

  // ---- 设备对端状态 -------------------------------------------------------

  setPeerStatus(name, status) {
    const prev = this.db.peers.get(name) ?? { name };
    this.db.peers.set(name, { ...prev, ...status, name, updatedAt: new Date().toISOString() });
  }

  // ---- 核心协调：分配 + 缺货任务 + 受阻解除 -------------------------------

  reconcile({ reason = 'unknown' } = {}) {
    const dossiers = buildPackageDossiers(this.db);

    // 1) 为所有需求按证据分配可兑现包装（已占用的同需求包装计为已覆盖）。
    for (const order of this.db.orders.values()) {
      for (const line of order.lines) {
        this.#allocateDemand(dossiers, {
          demandKey: `order:${order.id}:${line.id}`, scope: 'order', orderId: order.id, lineId: line.id, line,
          taskId: `pick-task:${order.id}:${line.id}`,
        });
      }
    }
    for (const task of this.db.tasks.values()) {
      if (task.source !== 'pick-def' || task.status === 'done') continue;
      // 占用扣减由 #allocateDemand 按 demandKey 自行计算。
      this.#allocateDemand(dossiers, {
        demandKey: `pick:${task.id}`, scope: 'pick-task', taskId: task.id, lineId: `pick:${task.id}`,
        line: { id: `pick:${task.id}`, sku: task.sku, qty: task.qty ?? 1, mode: 'same-sku', tray: task.tray ?? null },
      });
    }

    // 2) 重新评估缺口，为仍未满足的需求维护补货任务。
    const fresh = buildPackageDossiers(this.db);
    const evals = evaluateAll(this.db, fresh);
    const rtMatchKey = (sku, lot, tray) => `${sku}|${lot ?? 'any'}|${tray ?? 'any'}`;
    for (const ev of evals) {
      if (ev.gap <= 0) continue;
      const demandKey = ev.demandKey;
      const lotKey = ev.line.mode === 'fixed-lot' ? ev.line.lot : null;
      const tray = ev.line.tray ?? this.#inferTrayForSku(fresh, ev.line.sku);
      const matchKey = rtMatchKey(ev.line.sku, lotKey, tray);
      const existing = [...this.db.restockTasks.values()].find(rt =>
        rt.demandKeys.includes(demandKey) || rt._matchKey === matchKey);
      const blockGroup = this.#activeBlockGroup(tray, fresh);
      if (!existing) {
        const id = nextId('rt');
        const rt = {
          id, _matchKey: matchKey, sku: ev.line.sku, lot: lotKey,
          qty: ev.gap, tray, reason: ev.status === 'blocked' ? 'blocked-demand' : 'confirmed-shortage',
          demandKeys: [demandKey], status: blockGroup ? 'waiting-coverage' : 'assigned',
          readiness: blockGroup ? 'waiting-coverage' : 'actionable',
          holdReason: blockGroup ? blockGroup.reason : null, assignee: 'restocker',
          createdAt: new Date().toISOString(), allocations: [],
        };
        this.db.restockTasks.set(id, rt);
        this.audit('restock.raised', { restockTaskId: id, sku: rt.sku, qty: rt.qty, tray, readiness: rt.readiness, demandKey,
          evaluationStatus: ev.status, unresolved: ev.unresolvedAssets?.length ?? 0 });
      } else {
        existing.qty = Math.max(existing.qty, ev.gap);
        if (!existing.demandKeys.includes(demandKey)) existing.demandKeys.push(demandKey);
        // 人工补货任务可能没有货道；用首次需求推断补全（不覆盖调用方显式指定的货道）。
        if (!existing.tray && tray) { existing.tray = tray; existing._matchKey = rtMatchKey(existing.sku, existing.lot, tray); }
      }
    }

    // 3) 已被扫描入库/分配满足的补货任务：记录分配并在需求满足后标记完成。
    for (const rt of this.db.restockTasks.values()) {
      const coveredKeys = new Set();
      for (const key of rt.demandKeys) {
        const [scope, a, b] = key.split(':');
        let needQty = 1; let held = 0;
        if (scope === 'order') {
          const order = this.db.orders.get(a); const line = order?.lines.find(l => l.id === b);
          needQty = line?.qty ?? 1;
        } else if (scope === 'pick') {
          const task = this.db.tasks.get(a); needQty = task?.qty ?? 1;
        }
        held = [...this.db.occupations.values()].filter(o => o.demandKey === key && o.state === 'active').length;
        if (held >= needQty) coveredKeys.add(key);
      }
      rt.satisfiedDemandKeys = [...coveredKeys];
      if (rt.demandKeys.every(k => coveredKeys.has(k)) && rt.status !== 'completed') {
        rt.status = 'completed'; rt.completedAt = new Date().toISOString();
        this.audit('restock.completed', { restockTaskId: rt.id });
      }
    }

    // 4) 受阻货道恢复（覆盖恢复 + 限定清点已提交）后，放行依赖它的补货安排。
    for (const rt of this.db.restockTasks.values()) {
      if (rt.readiness !== 'waiting-coverage' || rt.status === 'completed') continue;
      const group = rt.tray ? this.#activeBlockGroup(rt.tray, fresh) : null;
      const counted = rt.tray && [...this.db.countSessions.values()].some(s => s.status === 'submitted' && s.trays.includes(rt.tray));
      if (!group && counted) {
        rt.readiness = 'actionable';
        rt.status = 'assigned';
        rt.holdReason = null;
        this.audit('restock.unblocked', { restockTaskId: rt.id, tray: rt.tray, reason });
      }
    }
    return this.snapshot();
  }

  #allocateDemand(dossiers, spec) {
    const { demandKey, line, taskId } = spec;
    const existing = [...this.db.occupations.values()].filter(o => o.demandKey === demandKey && o.state === 'active');
    const need = (line.qty ?? 1) - existing.length;
    if (need <= 0) { this.#ensureTask(spec, existing); return; }
    const plan = planLine(this.db, dossiers, { ...line, qty: need }, demandKey);
    const task = this.#ensureTask(spec, existing);
    for (const p of plan.plan) {
      // 冲突包装（已有出库凭证/双向冲突）不会出现在 plan 中；这里再守一道。
      const occ = this.db.occupations.get(p.tag);
      if (occ && occ.state === 'active') continue;
      this.#occupy(p.tag, {
        taskId, demandKey, orderId: spec.orderId ?? null, lineId: spec.lineId ?? null,
        basis: 'evidence-allocation', sinceWindow: p.window ?? null, tray: p.tray ?? null,
      });
      task.allocatedTags = [...new Set([...(task.allocatedTags ?? []), p.tag])];
      this.audit('allocation.made', { demandKey, taskId, tag: p.tag, tray: p.tray, grade: p.grade });
    }
    const heldAfter = [...this.db.occupations.values()].filter(o => o.demandKey === demandKey && o.state === 'active').length;
    if (task.status === 'open' && heldAfter > 0) task.status = 'allocated';
  }

  #ensureTask(spec, existingOccs) {
    const { taskId } = spec;
    let task = this.db.tasks.get(taskId);
    if (!task) {
      task = { id: taskId, source: spec.scope === 'order' ? 'order-line' : 'pick-def',
        sku: spec.line.sku, qty: spec.line.qty ?? 1, tray: spec.line.tray ?? null,
        status: existingOccs.length ? 'allocated' : 'open', proofIds: [], allocatedTags: existingOccs.map(o => o.tag),
        orderId: spec.orderId ?? null, lineId: spec.lineId ?? null, createdAt: new Date().toISOString() };
      this.db.tasks.set(taskId, task);
      this.audit('task.created', { taskId, sku: task.sku, qty: task.qty, forDemand: spec.demandKey });
    }
    return task;
  }

  #inferTrayForSku(dossiers, sku) {
    const scores = new Map();
    const gradeWeight = { 'count-authoritative': 100, 'scan-inspect': 90, 'independent-read': 80,
      'weight-aggregate': 20, 'move-claim': 15, 'shared-read': 10, 'declared': 5, 'unreliable-read': 1 };
    for (const d of dossiers.values()) {
      if (d.sku !== sku) continue;
      for (const a of d.assertions) {
        if (!a.tray) continue;
        if (a.kind === 'count-absent') continue;
        if (a.kind === 'weight' && a.participates === false) continue;
        const w = a.window ?? 0;
        scores.set(a.tray, (scores.get(a.tray) ?? 0) + (gradeWeight[a.grade] ?? 1) * (w + 1));
      }
      // 共享读区给出的候选托盘也计少量分。
      for (const a of d.assertions) {
        if (a.grade === 'shared-read') for (const t of a.trays ?? []) {
          if (t === a.tray) continue;
          scores.set(t, (scores.get(t) ?? 0) + 5 * ((a.window ?? 0) + 1));
        }
      }
    }
    return [...scores.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] ?? null;
  }

  // 货道是否仍处于“确实失去覆盖且未恢复/未清点”的受阻组。
  #activeBlockGroup(tray, dossiers) {
    if (!tray) return null;
    const zoneIds = this.db.trayZonesStatic.get(tray) ?? [];
    for (const z of zoneIds) {
      const hist = [...this.db.health.values()].filter(h => h.zone === z).sort((a, b) => a.window - b.window);
      const lastBad = [...hist].reverse().find(h => h.good === false);
      if (lastBad) {
        const recovered = hist.some(h => h.good === true && h.window > lastBad.window);
        const counted = this.db.counts.some(c => c.tray === tray && c.atWindow >= lastBad.window);
        if (!recovered && !counted) {
          return { type: 'coverage-lost', zone: z, tray, reason: `读区 ${z} 窗口 ${lastBad.window} 确认失效且未恢复/清点` };
        }
      }
    }
    // 该托盘存在未解决的位置冲突且没有提交过限定清点？保守视为周转歧义受阻。
    const unresolved = [...dossiers.values()].some(d =>
      (d.location.status === 'ambiguous' || d.location.status === 'outbound-conflict') &&
      (d.location.tray === tray || d.assertions.some(a => a.tray === tray)));
    const sessionDone = [...this.db.countSessions.values()].some(s => s.status === 'submitted' && s.trays.includes(tray));
    if (unresolved && !sessionDone) {
      return { type: 'turnover-ambiguity', tray, reason: `${tray} 存在未解决的周转歧义，需限定清点或覆盖恢复` };
    }
    return null;
  }

  snapshot() { return buildSnapshot(this.db); }
}

function diffCountView(before, after) {
  const byTray = new Map(after.map(v => [v.tray, v]));
  return before.map(b => {
    const a = byTray.get(b.tray);
    return {
      tray: b.tray,
      confirmedEmptyBefore: b.confirmedEmpty,
      confirmedEmptyAfter: a.confirmedEmpty,
      newlyConfirmedEmpty: a.confirmedEmpty && !b.confirmedEmpty ? [`${b.tray}:all`] : [],
      confirmedPresentAfter: a.confirmedPresent,
      stillUnknownLanes: a.lanesUnknown ? [b.tray] : [],
      unattributedBefore: b.unattributedCount,
      unattributedAfter: a.unattributedCount,
      protectedCommits: a.protectedCommits,
    };
  });
}

function badRequest(message) { const e = new Error(message); e.status = 400; e.code = 'bad-request'; return e; }
function notFound(message) { const e = new Error(message); e.status = 404; e.code = 'not-found'; return e; }

export { FIELD_STREAMS, badRequest, notFound };
