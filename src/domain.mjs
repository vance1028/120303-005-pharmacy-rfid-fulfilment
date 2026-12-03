// 纯领域逻辑：布局解释、称重约束、包装证据档案、需求分配与盘点视图。
// 所有函数只读取 db（由 store.mjs 维护的规范化状态），不做任何 IO。

import crypto from 'node:crypto';

export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return '[' + value.map(canonicalJson).join(',') + ']';
  const keys = Object.keys(value).sort();
  return '{' + keys.map(k => JSON.stringify(k) + ':' + canonicalJson(value[k])).join(',') + '}';
}

export function recordFingerprint(stream, record) {
  return crypto.createHash('sha1').update(stream + '\u0000' + canonicalJson(record)).digest('hex');
}

export const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));

// ---- 布局与读区覆盖 -------------------------------------------------------

// 某窗口下，一个读区在有效布局中挂在哪些托盘上。
// crossAisle 是读头搬移代次：记录的窗口之后（window > atWindow）新覆盖关系才生效，
// 且该代次给出的 zones 是该托盘在新代次下的覆盖集合（搬移后旧读区可能不再属于它）。
export function traysForZone(db, zone, window) {
  const result = new Set(db.zoneTraysStatic.get(zone) ?? []);
  for (const g of db.layoutChanges) {
    if (Number.isInteger(g.atWindow) && window > g.atWindow && Array.isArray(g.zones) && g.zones.includes(zone)) {
      result.add(g.tray);
    }
  }
  // 应用搬移代次对托盘覆盖集的替换：若某托盘在该窗口之后有代次记录，
  // 则以代次声明的覆盖为准（仅影响该代次列出的托盘）。
  for (const g of db.layoutChanges) {
    if (Number.isInteger(g.atWindow) && window > g.atWindow && g.tray) {
      const declared = new Set(g.zones ?? []);
      if (declared.has(zone) || db.trayZonesStatic.get(g.tray)?.includes(zone)) {
        // 该代次重排了此托盘的读区：不在声明集合里的旧区不再由它覆盖。
        if (!declared.has(zone)) result.delete(g.tray);
      }
      if (declared.has(zone)) result.add(g.tray);
    }
  }
  return [...result];
}

export function zonesForTray(db, tray, window) {
  let zones = new Set(db.trayZonesStatic.get(tray) ?? []);
  for (const g of db.layoutChanges) {
    if (g.tray === tray && Number.isInteger(g.atWindow) && window > g.atWindow) {
      // 新代次覆盖集合生效（替换语义）。
      zones = new Set(g.zones ?? []);
    }
  }
  return [...zones];
}

export function healthAt(db, window, zone) {
  return db.health.get(`${window}|${zone}`) ?? null;
}

// ---- 称重约束 -------------------------------------------------------------

// 在所有已知包装中寻找重量区间之和能解释 grams 的子集（数据规模很小，直接枚举）。
export function feasibleWeightSubsets(tags, grams, limit = 4096) {
  const list = [...tags.values()];
  const hits = [];
  const chosen = [];
  const dfs = (start, loSum, hiSum) => {
    if (hits.length >= limit) return;
    if (loSum <= grams && hiSum >= grams) {
      hits.push([...chosen]);
    }
    for (let i = start; i < list.length; i++) {
      const [lo, hi] = list[i].grams;
      chosen.push(list[i].tag);
      dfs(i + 1, loSum + lo, hiSum + hi);
      chosen.pop();
    }
  };
  dfs(0, 0, 0);
  return hits;
}

export function weightConsistent(tag, grams) {
  if (!tag?.grams) return false;
  const [lo, hi] = tag.grams;
  return grams >= lo && grams <= hi;
}

// ---- 包装证据档案 ---------------------------------------------------------

const STRENGTH_RANK = {
  'count-authoritative': 60,
  'scan-inspect': 55,
  'independent-read': 50,
  'weight-aggregate': 30,
  'shared-read': 25,
  'move-claim': 20,
  'declared': 10,
  'unreliable-read': 5,
};

function addAssertion(dossier, a) {
  dossier.assertions.push(a);
}

// 该包装的“在架/涉及”货道集合：只收正向或可兼容的证据，
// 排除盘点“不在场”和重量区间明确不包含该包装的称重行。
export function membershipTrays(d) {
  const trays = new Set();
  for (const a of d.assertions) {
    if (a.kind === 'count-absent') continue;
    if (a.kind === 'weight' && a.participates === false) continue;
    if (a.tray) trays.add(a.tray);
    for (const t of a.trays ?? []) trays.add(t);
  }
  if (d.location?.tray) trays.add(d.location.tray);
  return [...trays];
}

export function buildPackageDossiers(db) {
  const dossiers = new Map();
  for (const tag of db.tags.values()) {
    dossiers.set(tag.tag, {
      tag: tag.tag,
      sku: tag.sku,
      lot: tag.lot ?? null,
      grams: tag.grams,
      assertions: [],
      conflicts: [],
      location: { status: 'unlocated', tray: null, grade: null, window: null, reasons: [] },
      ownership: { state: 'free', taskId: null, proofId: null, device: null, offline: false },
      unattributedReasons: [],
    });
  }
  const ensure = (tagId) => {
    if (!dossiers.has(tagId)) {
      // 现场读到了主数据里没有的标签：先建临时档案，标记为未登记。
      dossiers.set(tagId, {
        tag: tagId, sku: null, lot: null, grams: null,
        assertions: [], conflicts: [],
        location: { status: 'unregistered', tray: null, grade: null, window: null, reasons: ['标签主数据未登记'] },
        ownership: { state: 'free', taskId: null, proofId: null, device: null, offline: false },
        unattributedReasons: ['标签主数据未登记'],
      });
    }
    return dossiers.get(tagId);
  };

  // 读区读数
  for (const r of db.observations) {
    if (!Array.isArray(r.tags)) continue;
    const health = healthAt(db, r.window, r.zone);
    for (const tagId of r.tags) {
      const d = ensure(tagId);
      const trays = traysForZone(db, r.zone, r.window);
      if (health?.good === false) {
        addAssertion(d, { kind: 'read', grade: 'unreliable-read', window: r.window, zone: r.zone, trays, seq: r.seq ?? null,
          detail: `读区 ${r.zone} 在窗口 ${r.window} 健康检查为失效` });
      } else if (trays.length === 1) {
        addAssertion(d, { kind: 'read', grade: 'independent-read', window: r.window, zone: r.zone, tray: trays[0], seq: r.seq ?? null,
          detail: `唯一归属读区 ${r.zone} 读到 ${tagId}` });
      } else if (trays.length > 1) {
        addAssertion(d, { kind: 'read', grade: 'shared-read', window: r.window, zone: r.zone, trays, seq: r.seq ?? null,
          detail: `相邻共享读区 ${r.zone} 读到 ${tagId}，可能位于 ${trays.join('/')}` });
      } else {
        addAssertion(d, { kind: 'read', grade: 'unreliable-read', window: r.window, zone: r.zone, trays: [], seq: r.seq ?? null,
          detail: `读区 ${r.zone} 在有效布局中无托盘归属` });
      }
    }
  }

  // 托盘称重（聚合约束）
  for (const w of db.weights) {
    const subsets = feasibleWeightSubsets(db.tags, w.grams);
    for (const [tagId, d] of dossiers) {
      const participates = subsets.some(s => s.includes(tagId));
      addAssertion(d, {
        kind: 'weight', grade: 'weight-aggregate', window: w.window, tray: w.tray, grams: w.grams, seq: w.seq ?? null,
        participates, feasibleSubsets: subsets.slice(0, 8),
        detail: `托盘 ${w.tray} 窗口 ${w.window} 称重 ${w.grams}g` + (participates ? '，重量区间可包含该包装' : '，重量组合不包含该包装'),
      });
    }
  }

  // 盘点清单（同窗同盘在重新移动前视为完整）
  for (const c of db.counts) {
    for (const tagId of c.tags ?? []) {
      const d = ensure(tagId);
      addAssertion(d, { kind: 'count-present', grade: 'count-authoritative', window: c.atWindow, tray: c.tray,
        operator: c.operator, sessionId: c.sessionId ?? null, seq: c.seq ?? null,
        detail: `盘点员 ${c.operator} 清点 ${c.tray} 确认有 ${tagId}` });
    }
    // 完整清单同时构成对该托盘其他已知标签的“不在场”证明。
    const listed = new Set(c.tags ?? []);
    for (const [tagId, d] of dossiers) {
      if (!listed.has(tagId)) {
        addAssertion(d, { kind: 'count-absent', grade: 'count-authoritative', window: c.atWindow, tray: c.tray,
          operator: c.operator, sessionId: c.sessionId ?? null, seq: c.seq ?? null,
          detail: `盘点员 ${c.operator} 的完整清单中 ${c.tray} 没有 ${tagId}` });
      }
    }
  }

  // 补货/退回回执（仓口签收只有身份与任务联系，不等于上架成功）
  for (const m of db.moves.values()) {
    const d = ensure(m.tag);
    addAssertion(d, { kind: 'move', grade: 'move-claim', window: m.atWindow ?? null, tray: m.tray, moveId: m.id,
      direction: m.kind, seq: m.seq ?? null,
      detail: `${m.kind === 'return' ? '代收退回' : '正常配送'}回执 ${m.id} 声称 ${m.tag} → ${m.tray}` });
  }

  // 混合箱暂收 / 开箱 / 逐件扫描
  const totes = aggregateTotes(db);
  for (const tote of totes.values()) {
    for (const tagId of tote.declaredTags) {
      const d = ensure(tagId);
      addAssertion(d, { kind: 'tote-declared', grade: 'declared', tray: tote.tray, toteId: tote.id, seq: tote.receiveSeq ?? null,
        detail: `暂收箱 ${tote.id} 申报含 ${tagId}` });
    }
    for (const ev of tote.inspections) {
      const d = ensure(ev.tag);
      addAssertion(d, { kind: 'tote-inspect', grade: 'scan-inspect', tray: tote.tray, toteId: tote.id,
        window: ev.atWindow ?? null, seq: ev.seq ?? null,
        detail: `箱 ${tote.id} 逐件扫描确认 ${ev.tag} 位于 ${tote.tray}` });
    }
  }

  // 手持机扫描凭证与占用
  for (const p of db.proofs.values()) {
    const d = ensure(p.tag);
    d.ownership = {
      state: 'occupied',
      taskId: p.pick,
      proofId: p.id,
      device: p.device,
      offline: !!p.offline,
      sinceWindow: p.atWindow ?? null,
    };
    addAssertion(d, { kind: 'handheld-scan', grade: 'independent-read' /* 手持实物扫描，身份明确 */,
      proofId: p.id, pickId: p.pick, device: p.device, offline: !!p.offline, seq: p.seq ?? null,
      detail: `手持机 ${p.device}${p.offline ? '（离线）' : ''} 扫描 ${p.tag}，关联拣货单 ${p.pick}` });
  }
  // 占用表（命令侧确认/分配也会写入）
  for (const [tagId, occ] of db.occupations) {
    const d = ensure(tagId);
    if (occ.state === 'active') {
      d.ownership = {
        state: 'occupied', taskId: occ.taskId, orderId: occ.orderId ?? null, demandKey: occ.demandKey ?? null,
        proofId: occ.proofId ?? null, device: occ.device ?? null, offline: !!occ.offline,
        sinceWindow: occ.sinceWindow ?? null, basis: occ.basis ?? 'allocation',
      };
    } else if (occ.state === 'confirmed') {
      d.ownership = {
        state: 'outbound', taskId: occ.taskId, demandKey: occ.demandKey ?? null, proofId: occ.proofId ?? null,
        device: occ.device ?? null, confirmedAt: occ.confirmedAt ?? null,
        confirmedAtWindow: occ.confirmedAtWindow ?? null, voucherId: occ.voucherId ?? null,
      };
    }
  }

  // 推断位置结论与冲突
  for (const d of dossiers.values()) {
    resolveLocation(d, db);
  }
  return dossiers;
}

function evidenceLater(a, b) {
  // 业务窗口都齐全时以窗口为准；任一缺窗口时以到达序号（摄入顺序）为准。
  const wa = Number.isInteger(a.window) ? a.window : null;
  const wb = Number.isInteger(b.window) ? b.window : null;
  if (wa !== null && wb !== null && wa !== wb) return wa > wb;
  return (a.seq ?? 0) > (b.seq ?? 0);
}

function resolveLocation(d, db) {
  const positive = d.assertions.filter(a =>
    ['count-authoritative', 'scan-inspect', 'independent-read'].includes(a.grade) &&
    a.tray && a.kind !== 'count-absent');
  const strongByTray = new Map();
  for (const a of positive) {
    const cur = strongByTray.get(a.tray) ?? { grade: 0, window: null, seq: 0, assert: null, kinds: [] };
    const rank = STRENGTH_RANK[a.grade];
    if (rank > cur.grade ||
        (rank === cur.grade && (a.seq ?? 0) > (cur.seq ?? 0)) ||
        (rank === cur.grade && (a.seq ?? 0) === (cur.seq ?? 0) && (a.window ?? -1) > (cur.window ?? -1))) {
      cur.grade = rank;
      cur.window = a.window ?? cur.window;
      cur.seq = a.seq ?? cur.seq;
      cur.assert = a;
    }
    cur.kinds.push(a.grade);
    strongByTray.set(a.tray, cur);
  }

  const absent = d.assertions.filter(a => a.grade === 'count-authoritative' && a.kind === 'count-absent');
  const conflicts = [];

  // 已出库（精确确认）优先：不再算作在架库存。
  if (d.ownership.state === 'outbound') {
    d.location.status = 'outbound';
    d.location.reasons.push('已凭明确实物扫描确认出库，兑现记录保留');
    // 若之后又有移入方向证据，构成双向冲突，而不是把它重新算成可用。
    const inbound = d.assertions.filter(a =>
      ['move-claim', 'scan-inspect', 'declared', 'count-authoritative'].includes(a.grade) &&
      (a.kind === 'move' ? a.direction === 'delivery' || a.direction === 'return' : true));
    const laterInbound = inbound.filter(a => (a.window ?? -1) >= (d.ownership.confirmedAtWindow ?? -1));
    if (laterInbound.length || d.assertions.some(a => a.kind === 'tote-inspect')) {
      conflicts.push({
        type: 'outbound-vs-inbound',
        detail: '同一包装已有手持出库凭证，之后又出现移入/退回证据；两个方向不能同时计为可用',
        evidence: d.assertions.filter(a => ['move-claim', 'scan-inspect', 'tote-declared'].includes(a.grade)).map(a => a.detail),
      });
      d.location.status = 'outbound-conflict';
    }
    d.conflicts.push(...conflicts);
    return;
  }

  // 活跃占用：身份归属明确，位置证据仅作上下文；绝不因一条邻区读数改派。
  if (d.ownership.state === 'occupied') {
    d.location.status = 'occupied';
    let topTray = null;
    if (strongByTray.size === 1) {
      const [tray, info] = [...strongByTray.entries()][0];
      topTray = tray;
      d.location.tray = tray; d.location.grade = info.kinds[0]; d.location.window = info.window;
    } else if (strongByTray.size > 1) {
      d.location.status = 'ambiguous';
      d.conflicts.push({ type: 'multi-location', detail: `占用包装同时有指向多个货道的强证据：${[...strongByTray.keys()].join('、')}` });
    }
    // 仅当占用包装最强定位所在货道出现空秤/完整清点不在场，而相邻共享区又仍上报它时，
    // 才记录周转歧义；其他货道的旧称重行不构成冲突。
    if (topTray) {
      const emptyAtTop = d.assertions.some(a => a.tray === topTray &&
        ((a.kind === 'weight' && a.grams === 0) || a.kind === 'count-absent'));
      const sharedLater = d.assertions.some(a => a.grade === 'shared-read' &&
        (a.window ?? -1) >= (d.location.window ?? -1));
      if (emptyAtTop && sharedLater) {
        d.conflicts.push({
          type: 'turnover-ambiguity',
          detail: `已占用包装的核实货道 ${topTray} 出现空秤/清点不在场，相邻共享读区却仍上报它；仅凭一条读数不能改派`,
        });
      }
    }
    d.conflicts.push(...conflicts);
    return;
  }

  // 未占用包装的位置判定
  if (strongByTray.size === 1) {
    const [tray, info] = [...strongByTray.entries()][0];
    // 只有“晚于”最强在场证明的完整清点不在场才构成矛盾；之后的逐件扫描/清点可推翻旧缺席。
    const contradictedByAbsent = absent.some(a => a.tray === tray && (!info.assert || evidenceLater(a, info.assert)));
    if (contradictedByAbsent) {
      d.location.status = 'ambiguous';
      d.location.tray = tray;
      d.conflicts.push({ type: 'present-vs-count-absent', detail: `强证据指向 ${tray}，但该托盘完整清点清单不含此包装` });
    } else {
      d.location.status = 'confirmed';
      d.location.tray = tray;
      d.location.grade = info.kinds[0];
      d.location.window = info.window;
      d.location.reasons.push(...info.kinds);
      return;
    }
  } else if (strongByTray.size > 1) {
    d.location.status = 'ambiguous';
    d.conflicts.push({ type: 'multi-location', detail: `强证据指向多个货道：${[...strongByTray.keys()].join('、')}` });
  } else {
    const weak = d.assertions.filter(a =>
      ['shared-read', 'weight-aggregate', 'move-claim', 'declared'].includes(a.grade) &&
      !(a.kind === 'weight' && a.participates === false));
    if (weak.length) {
      d.location.status = 'provisional';
      const sharedTrays = new Set();
      for (const a of weak) {
        if (a.tray) sharedTrays.add(a.tray);
        for (const t of a.trays ?? []) sharedTrays.add(t);
      }
      d.location.tray = [...sharedTrays][0] ?? null;
      d.location.reasons.push('仅有共享读数/聚合称重/回执/申报等弱证据，不构成独立定位证明');
    } else {
      d.location.status = 'unlocated';
      d.location.reasons.push('没有任何定位证据');
    }
  }

  // 申报了但没有逐件扫描/清点佐证的包装，计入托盘“可能无归属”。
  const declaredOnly = d.assertions.some(a => a.grade === 'declared') &&
    !d.assertions.some(a => ['scan-inspect', 'count-authoritative'].includes(a.grade) && a.kind !== 'count-absent');
  if (declaredOnly && d.location.status !== 'confirmed') {
    d.unattributedReasons.push('箱内申报但未见逐件扫描或清点确认');
  }
  d.conflicts.push(...conflicts);
}

// ---- 混合箱聚合 -----------------------------------------------------------

export function aggregateTotes(db) {
  const totes = new Map();
  for (const ev of db.toteEvents) {
    if (!totes.has(ev.id)) {
      totes.set(ev.id, { id: ev.id, tray: ev.tray, declaredTags: [], opened: false, inspections: [], events: [], receiveSeq: null });
    }
    const t = totes.get(ev.id);
    t.events.push(ev);
    if (ev.kind === 'receive') {
      t.tray = ev.tray ?? t.tray;
      t.declaredTags = [...(ev.declaredTags ?? [])];
      t.receiveSeq = ev.seq ?? null;
      if (ev.restockTaskId) t.restockTaskId = ev.restockTaskId;
      if (ev.operator) t.operator = ev.operator;
    } else if (ev.kind === 'open') {
      t.opened = true;
      t.openedAt = ev.atWindow ?? null;
    } else if (ev.kind === 'inspect-tag') {
      t.inspections.push({ tag: ev.tag, atWindow: ev.atWindow ?? null, device: ev.device ?? null, seq: ev.seq ?? null });
      if (!t.declaredTags.includes(ev.tag)) t.declaredTags.push(ev.tag);
    }
  }
  return totes;
}

// 托盘维度的“可能仍无归属包装”：某盘上有移入/申报/共享读数等在场主张，
// 却没有在该盘的独立/逐件/清点强证明；已被别处权威确认且无活跃入库流程的旧读数不算。
export function buildTrayAttribution(db, dossiers) {
  const result = new Map();
  const ensure = (tray) => {
    if (!result.has(tray)) result.set(tray, { tray, count: 0, tags: [] });
    return result.get(tray);
  };
  const trayIds = new Set([
    ...db.trayZonesStatic.keys(),
    ...db.counts.map(c => c.tray),
    ...db.moves.values().map(m => m.tray).filter(Boolean),
    ...db.toteEvents.map(e => e.tray).filter(Boolean),
  ]);
  for (const tray of trayIds) {
    for (const d of dossiers.values()) {
      const claims = d.assertions.filter(a => {
        if (a.kind === 'count-absent') return false;
        if (a.kind === 'weight' && a.participates === false) return false;
        return a.tray === tray || (a.trays ?? []).includes(tray);
      });
      if (!claims.length) continue;
      const isStrongClaim = a =>
        (a.grade === 'count-authoritative' && a.kind !== 'count-absent') ||
        a.grade === 'scan-inspect' || a.grade === 'independent-read';
      const strongAtTray = claims.some(isStrongClaim);
      const occHere = db.occupations.get(d.tag);
      // 强证明只在包装自由、或占用货道与该盘一致时才算落实；
      // 已被别的任务占用/已出库的标签在该盘出现扫描，属于方向冲突而非归属落实。
      if (strongAtTray && (d.ownership.state === 'free' || (occHere?.state === 'active' && occHere.tray === tray))) continue;
      const countedAbsent = d.assertions.some(a => a.kind === 'count-absent' && a.tray === tray);
      const strongElsewhere = d.assertions.some(a => isStrongClaim(a) && a.tray && a.tray !== tray);
      const hasActiveInbound = claims.some(a => a.kind === 'tote-declared' || a.kind === 'move' || a.kind === 'tote-inspect');
      if ((countedAbsent || strongElsewhere) && !hasActiveInbound) continue;

      const reasons = [];
      if (d.ownership.state === 'occupied') {
        reasons.push(`标签已被任务 ${d.ownership.taskId} 占用（依据 ${d.ownership.proofId ?? d.ownership.basis ?? '分配'}），该货道的移入/申报未经逐件核验，不能重复计为可用`);
      } else if (d.ownership.state === 'outbound') {
        reasons.push('该标签已有手持出库凭证，与本盘移入证据构成方向冲突');
      }
      if (claims.some(a => a.kind === 'tote-declared')) reasons.push('暂收箱申报包含该包装，但尚无逐件扫描');
      if (claims.some(a => a.kind === 'move')) reasons.push('存在配送/退回回执但仓口签收不代表上架完成');
      if (claims.some(a => a.grade === 'shared-read')) reasons.push('来自相邻共享读区的读数，货道归属不唯一');
      if (claims.some(a => a.kind === 'weight' && a.grams !== 0)) reasons.push('仅有托盘聚合称重约束');
      if (countedAbsent) reasons.push('该盘最新完整清点清单不含此包装');
      if (!reasons.length) reasons.push('缺少该货道的独立定位证明');

      const row = ensure(tray);
      row.count += 1;
      row.tags.push({ tag: d.tag, sku: d.sku, lot: d.lot, status: d.location.status, reasons: [...new Set(reasons)] });
    }
  }
  return [...result.values()].map(r => ({ tray: r.tray, count: r.tags.length, tags: r.tags }));
}

// ---- 覆盖 / 不确定组 ------------------------------------------------------

export function buildCoverage(db, dossiers) {
  const zones = new Map();
  for (const [zone, trays] of db.zoneTraysStatic) {
    zones.set(zone, { zone, staticTrays: [...trays], healthByWindow: [], effectiveTraysByWindow: new Map() });
  }
  for (const h of db.health.values()) {
    if (!zones.has(h.zone)) zones.set(h.zone, { zone: h.zone, staticTrays: [], healthByWindow: [], effectiveTraysByWindow: new Map() });
    zones.get(h.zone).healthByWindow.push(h);
  }
  for (const z of zones.values()) {
    z.healthByWindow.sort((a, b) => a.window - b.window);
    z.latestHealth = z.healthByWindow.at(-1) ?? null;
    const windows = new Set([...z.healthByWindow.map(h => h.window), ...db.observations.filter(o => o.zone === z.zone).map(o => o.window)]);
    for (const w of windows) z.effectiveTraysByWindow.set(w, traysForZone(db, z.zone, w));
  }

  const incidents = [];
  for (const z of zones.values()) {
    const bad = z.healthByWindow.filter(h => h.good === false);
    if (bad.length) {
      const lastBad = bad.at(-1);
      // 窗口 4 及以后若已有 good:true，则视为恢复。
      const recovered = z.healthByWindow.some(h => h.good === true && h.window > lastBad.window);
      incidents.push({
        type: 'reader-coverage-lost',
        zone: z.zone,
        window: lastBad.window,
        good: false,
        recovered,
        recoveredAtWindow: recovered ? z.healthByWindow.filter(h => h.good === true && h.window > lastBad.window).at(0).window : null,
        affectedTrays: [...new Set([...z.staticTrays, ...traysForZone(db, z.zone, lastBad.window)])],
      });
    }
  }
  // 搬移代次造成的覆盖关系变化
  const layoutShifts = db.layoutChanges.map(g => ({ ...g, effectiveAfterWindow: g.atWindow }));
  return { zones: [...zones.values()], incidents, layoutShifts };
}

// 把相连的问题读区/托盘合并为“不确定组”。
export function buildUncertainGroups(db, dossiers, coverage) {
  const issues = [];
  for (const inc of coverage.incidents) {
    if (!inc.recovered) issues.push({ kind: 'coverage-lost', zone: inc.zone, trays: inc.affectedTrays, ref: inc });
  }
  for (const shift of coverage.layoutShifts) {
    issues.push({ kind: 'layout-shift', tray: shift.tray, zones: shift.zones, atWindow: shift.atWindow,
      detail: `读头搬移代次 ${shift.layout}：窗口 ${shift.atWindow} 之后 ${shift.tray} 覆盖 ${(shift.zones ?? []).join('/')}` });
  }
  for (const d of dossiers.values()) {
    if (['ambiguous', 'outbound-conflict'].includes(d.location.status)) {
      issues.push({ kind: 'inventory-ambiguity', tag: d.tag, sku: d.sku, trays: membershipTrays(d),
        status: d.location.status, conflicts: d.conflicts });
    }
    if (d.unattributedReasons.length) {
      issues.push({ kind: 'unattributed-package', tag: d.tag, trays: membershipTrays(d), reasons: d.unattributedReasons });
    }
  }
  // 托盘维度无归属数量：统一由 buildTrayAttribution 给出。
  const trayUnattributed = buildTrayAttribution(db, dossiers);
  return { trayUnattributed, issues };
}

// ---- 盘点视图（清点前后必须看到的三类信息） -------------------------------

export function buildCountView(db, dossiers, trayIds) {
  const attribution = buildTrayAttribution(db, dossiers);
  return trayIds.map(trayId => {
    const staticZones = db.trayZonesStatic.get(trayId) ?? [];
    const latestCount = [...db.counts.filter(c => c.tray === trayId)].sort((a, b) => b.atWindow - a.atWindow)[0] ?? null;
    const latestWeight = [...db.weights.filter(w => w.tray === trayId)].sort((a, b) => b.window - a.window)[0] ?? null;
    const coverage = buildCoverage(db, dossiers);
    const zoneStates = coverage.zones.filter(z => z.staticTrays.includes(trayId) ||
      z.effectiveTraysByWindow.get(latestWeight?.window ?? 0)?.includes(trayId));
    const coverageLost = zoneStates.some(z => z.latestHealth?.good === false);
    const coverageUnknown = zoneStates.every(z => !z.latestHealth);
    const coverageIncidents = coverage.incidents.filter(i =>
      i.affectedTrays.includes(trayId) || (zoneStates.some(z => z.zone === i.zone)));

    const onTray = [...dossiers.values()].filter(d => membershipTrays(d).includes(trayId));
    const confirmedPresent = latestCount ? [...latestCount.tags] :
      onTray.filter(d => d.location.status === 'confirmed' && d.location.tray === trayId).map(d => d.tag);
    const confirmedEmpty = !!latestCount && (latestCount.tags ?? []).length === 0;

    const unattributed = (attribution.find(a => a.tray === trayId)?.tags ?? []).map(t => ({
      tag: t.tag, sku: t.sku, status: t.status, reasons: t.reasons,
    }));

    const protectedCommits = [];
    for (const occ of db.occupations.values()) {
      if (occ.state !== 'active') continue;
      const d = dossiers.get(occ.tag);
      const strongAtTray = !!d?.assertions.some(a =>
        (a.grade === 'independent-read' || a.grade === 'scan-inspect' ||
          (a.grade === 'count-authoritative' && a.kind !== 'count-absent')) && a.tray === trayId);
      const locAtTray = d?.location.tray === trayId;
      // 已承诺拣货的占用标签在该盘有强定位/当前位置时，清点不得自动撤销。
      if (strongAtTray || locAtTray || occ.protectedTrays?.includes(trayId)) {
        protectedCommits.push({ taskId: occ.taskId, tag: occ.tag, device: occ.device ?? null,
          proofId: occ.proofId ?? null, reason: '已有手持实物扫描/占用承诺，清点结果不得自动撤销该拣货' });
      }
    }

    return {
      tray: trayId,
      zones: staticZones,
      confirmedEmpty,
      confirmedEmptySlots: confirmedEmpty ? [`${trayId}:all`] : [],
      confirmedPresent,
      lastCount: latestCount ? { atWindow: latestCount.atWindow, operator: latestCount.operator, tags: latestCount.tags } : null,
      lastWeight: latestWeight ? { window: latestWeight.window, grams: latestWeight.grams } : null,
      coverageLost,
      coverageUnknown,
      coverageIncidents,
      lanesUnknown: coverageUnknown && !latestCount,
      unattributedCount: unattributed.length,
      unattributed,
      protectedCommits,
    };
  });
}

// ---- 需求分配 -------------------------------------------------------------

// 返回某条需求行可使用的包装分配方案（不修改状态）。
// selfDemandKey 为本需求自身的占用键：已由本需求占用的包装计为已覆盖，不算阻塞。
export function planLine(db, dossiers, line, selfDemandKey = null) {
  const needQty = Math.max(0, line.qty ?? 1);
  const candidates = [...dossiers.values()].filter(d => {
    if (d.sku !== line.sku) return false;
    if (line.mode === 'fixed-lot') {
      return d.lot === line.lot; // 锁定合成批号：绝不接受同品种其他封签
    }
    return true; // same-sku：同品种其他封签可接受
  });

  const allocatable = [];
  const blocked = [];
  let selfAllocated = 0;
  for (const d of candidates) {
    const occ = db.occupations.get(d.tag);
    if (occ && occ.state === 'active' && occ.demandKey === selfDemandKey) {
      selfAllocated += 1;
      continue;
    }
    if (d.ownership.state === 'outbound' || (occ && occ.state === 'confirmed')) {
      blocked.push({ tag: d.tag, lot: d.lot, reason: 'already-outbound', detail: '该包装已凭确认出库' });
      continue;
    }
    if (occ && occ.state === 'active') {
      blocked.push({ tag: d.tag, lot: d.lot, reason: 'occupied-by-task', taskId: occ.taskId,
        detail: `已被拣货任务 ${occ.taskId} 占用（手持已核实），不能改派` });
      continue;
    }
    if (d.location.status === 'confirmed') {
      if (line.tray && d.location.tray && d.location.tray !== line.tray) {
        blocked.push({ tag: d.tag, lot: d.lot, reason: 'different-tray', tray: d.location.tray, detail: `独立定位在 ${d.location.tray}，需求指定 ${line.tray}` });
        continue;
      }
      allocatable.push({ tag: d.tag, lot: d.lot, tray: d.location.tray, grade: d.location.grade, window: d.location.window });
    } else if (d.location.status === 'provisional') {
      // 弱证据库存不用于兑现承诺，只作为线索。
      blocked.push({ tag: d.tag, lot: d.lot, reason: 'weak-location-evidence', status: d.location.status,
        detail: '仅有共享/聚合/申报证据，不具备独立定位证明' });
    } else {
      blocked.push({ tag: d.tag, lot: d.lot, reason: d.location.status === 'ambiguous' ? 'location-ambiguous' : 'unlocated',
        status: d.location.status, detail: '位置冲突或无法定位，不能计入可兑现库存' });
    }
  }

  // 优先选择与指定货道一致、证据更强、窗口更新的包装。
  allocatable.sort((a, b) =>
    (b.window ?? -1) - (a.window ?? -1) ||
    STRENGTH_RANK[b.grade] - STRENGTH_RANK[a.grade] || a.tag.localeCompare(b.tag));

  const remaining = Math.max(0, needQty - selfAllocated);
  const plan = allocatable.slice(0, remaining);
  const covered = selfAllocated + plan.length;
  const gap = needQty - covered;

  let status;
  if (gap === 0) status = 'fulfillable';
  else if (blocked.some(b => b.reason === 'occupied-by-task' || b.reason === 'location-ambiguous' || b.reason === 'weak-location-evidence')) {
    status = 'blocked'; // 有候选但被占用/歧义卡住
  } else {
    status = 'shortage'; // 没有任何具备证明的候选 → 真正缺货
  }

  return {
    line,
    demandKey: selfDemandKey,
    status,
    needQty,
    selfAllocated,
    covered,
    gap,
    plan,
    candidates: candidates.map(d => ({ tag: d.tag, sku: d.sku, lot: d.lot, locationStatus: d.location.status, tray: d.location.tray, ownership: d.ownership.state })),
    blocked,
    // 无法定位/歧义的包装单独列示，绝不顺手补进缺货数量。
    unresolvedAssets: candidates
      .filter(d => ['ambiguous', 'unlocated', 'provisional', 'outbound-conflict'].includes(d.location.status))
      .map(d => ({ tag: d.tag, lot: d.lot, status: d.location.status, reasons: d.location.reasons })),
  };
}

// 汇总所有需求（种子 need + API 订单行 + 未分配的种子 pick 任务）的评估。
export function evaluateAll(db, dossiers) {
  const lines = [];
  for (const order of db.orders.values()) {
    for (const line of order.lines) {
      const demandKey = `order:${order.id}:${line.id}`;
      const r = planLine(db, dossiers, line, demandKey);
      lines.push({ scope: 'order', orderId: order.id, lineId: line.id, demandKey, ...r });
    }
  }
  for (const task of db.tasks.values()) {
    if (task.source !== 'pick-def') continue;
    if (task.status === 'done') continue;
    const demandKey = `pick:${task.id}`;
    const held = [...db.occupations.values()].filter(o => o.demandKey === demandKey && o.state === 'active').length;
    const need = Math.max(0, (task.qty ?? 1) - held);
    if (need === 0) continue;
    // 种子拣货单本身也是需求；已占用的标签通过 selfDemandKey 计为已覆盖。
    const line = { id: `pick:${task.id}`, sku: task.sku, qty: need, mode: 'same-sku', tray: task.tray ?? null };
    const r = planLine(db, dossiers, line, demandKey);
    lines.push({ scope: 'pick-task', orderId: null, taskId: task.id, lineId: line.id, demandKey, ...r });
  }
  return lines;
}

export function buildSnapshot(db) {
  const dossiers = buildPackageDossiers(db);
  const coverage = buildCoverage(db, dossiers);
  const groups = buildUncertainGroups(db, dossiers, coverage);
  const evaluations = evaluateAll(db, dossiers);
  const trayIds = [...new Set([...db.trayZonesStatic.keys(), ...db.toteEvents.map(e => e.tray).filter(Boolean),
    ...db.counts.map(c => c.tray), ...db.moves.values().map(m => m.tray)])];
  const trayViews = buildCountView(db, dossiers, trayIds);
  return {
    generatedAt: new Date().toISOString(),
    packages: [...dossiers.values()].map(d => ({
      tag: d.tag, sku: d.sku, lot: d.lot, grams: d.grams,
      location: d.location, ownership: d.ownership, conflicts: d.conflicts,
      unattributedReasons: d.unattributedReasons,
      evidence: d.assertions.map(a => ({ kind: a.kind, grade: a.grade, window: a.window ?? null, tray: a.tray ?? null, zone: a.zone ?? null, detail: a.detail })),
    })),
    coverage: {
      zones: coverage.zones.map(z => ({ zone: z.zone, staticTrays: z.staticTrays, latestHealth: z.latestHealth, healthByWindow: z.healthByWindow })),
      incidents: coverage.incidents,
      layoutShifts: coverage.layoutShifts,
    },
    uncertainGroups: groups.issues,
    trayUnattributed: groups.trayUnattributed,
    trayViews,
    evaluations,
    orders: [...db.orders.values()],
    pickTasks: [...db.tasks.values()],
    occupations: [...db.occupations.values()],
    vouchers: [...db.vouchers.values()],
    fulfillments: db.fulfillments,
    restockTasks: [...db.restockTasks.values()],
    countSessions: [...db.countSessions.values()],
    borrows: [...db.borrows.values()],
    totes: [...aggregateTotes(db).values()],
    moves: [...db.moves.values()],
    counts: db.counts,
    auditTail: db.audit.slice(-50),
    seq: db.seq,
  };
}
