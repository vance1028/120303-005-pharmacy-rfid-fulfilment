import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const peerPath = fileURLToPath(new URL('../tools/fixture-peer.mjs', import.meta.url));
const file = fileURLToPath(new URL('../inputs.json', import.meta.url));
const input = JSON.parse(await readFile(file, 'utf8'));
const stream = "crossAisle";

test('独立设备进程接受重连并传输指定页，命令只确认收讫', { timeout: 5000 }, async t => {
  const process = spawn(globalThis.process.execPath, [peerPath, file], { stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(process, 'exit');
  t.after(async () => {
    process.kill();
    await exited;
  });
  const stdout = createInterface({ input: process.stdout });
  const first = JSON.parse((await once(stdout, 'line'))[0]);

  async function request(payload, frames) {
    const socket = createConnection({ host: '127.0.0.1', port: first.port });
    try {
      const lines = createInterface({ input: socket });
      const results = [];
      const received = new Promise((resolve, reject) => {
        socket.once('error', reject);
        lines.on('line', line => {
          results.push(JSON.parse(line));
          if (results.length === frames) resolve(results);
        });
      });
      socket.write(JSON.stringify(payload) + '\n');
      return await received;
    } finally {
      socket.destroy();
    }
  }

  const page = await request({ op: 'poll', stream, offset: 0, limit: 1 }, 2);
  assert.deepEqual(page, [
    { kind: 'input', stream, offset: 0, record: input[stream][0] },
    { kind: 'end', next: 1, complete: false },
  ]);
  const next = await request({ op: 'poll', stream, offset: page[1].next, limit: 1 }, 2);
  assert.deepEqual(next[0].record, input[stream][1]);
  const logged = once(stdout, 'line');
  const cmd = { op: 'command', id: 'wire-01', data: { kind: 'sample' } };
  assert.deepEqual(await request(cmd, 1), [{ kind: 'transport-ack', id: cmd.id }]);
  assert.deepEqual(JSON.parse((await logged)[0]), { kind: 'received-command', id: cmd.id, data: cmd.data });
});

