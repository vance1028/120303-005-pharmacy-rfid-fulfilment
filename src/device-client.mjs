// 本地设备替身 TCP 客户端：沿用 tools/fixture-peer.mjs 的一行一 JSON 约定。
// 读头与手持机分别建立轮询角色；command 只取得 transport-ack（仅表示收到字节），
// 业务结果仍以后续现场来件为准。

import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import { EventEmitter } from 'node:events';

function connect({ host = '127.0.0.1', port, timeoutMs = 5000 }) {
  return new Promise((resolve, reject) => {
    const socket = createConnection({ host, port });
    const timer = setTimeout(() => {
      socket.destroy(new Error(`连接设备 ${host}:${port} 超时`));
    }, timeoutMs);
    socket.once('connect', () => { clearTimeout(timer); resolve(socket); });
    socket.once('error', (err) => { clearTimeout(timer); reject(err); });
  });
}

// 发起一次 poll，收集到 kind=end 为止，返回 { frames, records, next, complete }。
export async function pollStream(peer, { stream, offset = 0, limit = 100 }) {
  const socket = await connect(peer);
  const lines = createInterface({ input: socket, crlfDelay: Infinity });
  const frames = [];
  let settled = false;
  try {
    const done = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        reject(new Error(`poll ${stream} offset=${offset} 等待 end 超时`));
      }, 8000);
      lines.on('line', (line) => {
        let frame;
        try { frame = JSON.parse(line); } catch { return; }
        frames.push(frame);
        if (frame.kind === 'end') {
          settled = true;
          clearTimeout(timer);
          resolve(frame);
        }
        if (frame.error) {
          settled = true;
          clearTimeout(timer);
          reject(new Error(frame.error));
        }
      });
      socket.on('error', (err) => { if (!settled) { settled = true; clearTimeout(timer); reject(err); } });
    });
    socket.write(JSON.stringify({ op: 'poll', stream, offset, limit }) + '\n');
    const end = await done;
    return {
      frames,
      records: frames.filter(f => f.kind === 'input').map(f => ({ offset: f.offset, record: f.record })),
      next: end.next,
      complete: end.complete,
    };
  } finally {
    lines.close();
    socket.destroy();
  }
}

// 发送控制/办理命令，等待同一 id 的 transport-ack。
export async function sendCommand(peer, { id, data, timeoutMs = 5000 }) {
  if (!id) throw new Error('command 需要 id');
  const socket = await connect(peer);
  const lines = createInterface({ input: socket, crlfDelay: Infinity });
  try {
    const ack = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`command ${id} 未收到 transport-ack`)), timeoutMs);
      lines.on('line', (line) => {
        let frame;
        try { frame = JSON.parse(line); } catch { return; }
        if (frame.kind === 'transport-ack' && frame.id === id) {
          clearTimeout(timer);
          resolve(frame);
        }
        if (frame.error) { clearTimeout(timer); reject(new Error(frame.error)); }
      });
      socket.on('error', reject);
      socket.write(JSON.stringify({ op: 'command', id, data }) + '\n');
    });
    return ack;
  } finally {
    lines.close();
    socket.destroy();
  }
}

// 角色化轮询器：为一个设备对端的若干数据流维护传输偏移，把记录喂给 Store。
export class DevicePoller extends EventEmitter {
  constructor({ name, role, host, port, streams, store, intervalMs = 1000, limit = 100 }) {
    super();
    this.name = name;
    this.role = role; // 'reader' | 'handheld' | 'peer'
    this.peer = { host, port: Number(port) };
    this.streams = streams;
    this.store = store;
    this.intervalMs = intervalMs;
    this.limit = limit;
    this.offsets = Object.fromEntries(streams.map(s => [s, 0]));
    this.running = false;
    this.timer = null;
    this.stats = { polls: 0, delivered: 0, duplicates: 0, errors: 0, lastError: null, lastPollAt: null };
  }

  status() {
    return { name: this.name, role: this.role, peer: this.peer, streams: this.streams,
      offsets: { ...this.offsets }, running: this.running, stats: { ...this.stats } };
  }

  start() {
    if (this.running) return;
    this.running = true;
    this.#loop();
  }

  stop() {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    this.timer = null;
  }

  async #loop() {
    while (this.running) {
      try {
        await this.#tick();
      } catch (err) {
        this.stats.errors += 1;
        this.stats.lastError = err.message;
        this.emit('error', err);
        this.store?.setPeerStatus?.(this.name, { status: 'error', error: err.message });
      }
      if (!this.running) break;
      await new Promise(r => { this.timer = setTimeout(r, this.intervalMs); });
    }
  }

  async #tick() {
    for (const stream of this.streams) {
      if (!this.running) break;
      const offset = this.offsets[stream] ?? 0;
      const page = await pollStream(this.peer, { stream, offset, limit: this.limit });
      this.stats.polls += 1;
      this.stats.lastPollAt = new Date().toISOString();
      for (const item of page.records) {
        const result = this.store.ingestPacket(stream, item.record,
          { source: `tcp:${this.name}:${this.role}`, offset: item.offset });
        if (result.duplicate) this.stats.duplicates += 1;
        else { this.stats.delivered += 1; this.emit('record', { stream, ...item }); }
      }
      this.offsets[stream] = page.next;
      this.store?.setPeerStatus?.(this.name, { status: 'polling', ...this.status().stats, offsets: { ...this.offsets } });
      if (!page.complete) {
        // 一页没读完，立即继续同流；否则下一轮再轮询（替身不会主动推）。
        continue;
      }
    }
  }

  async command(id, data) {
    const ack = await sendCommand(this.peer, { id, data });
    this.emit('command-ack', { id, ack });
    return ack;
  }
}
