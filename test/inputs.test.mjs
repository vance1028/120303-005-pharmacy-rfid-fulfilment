import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import test from 'node:test';
import { packets, send } from '../tools/device-feed.mjs';

const file = new URL('../inputs.json', import.meta.url);
const input = JSON.parse(await readFile(file, 'utf8'));

const stream = "observations";

test('现场来件包含用于联调的字段关系', () => {
  assert.ok(input.shelves.some(a => input.shelves.some(b => a.tray !== b.tray && a.zones.some(zone => b.zones.includes(zone)))));
  assert.ok(input.observations.some(row => row.tags?.includes(input.proofs[0].tag) && row.window === 2));
  assert.ok(input.readHealth.some(row => row.good === false));
  assert.ok(input.moves.some(move => move.kind === 'return' && input.proofs.some(proof => proof.tag === move.tag)));
  assert.ok(input.need.some(row=>row.mode==='fixed-lot' && input.productLots.some(tag=>tag.lot===row.lot)));
  assert.equal(input.mixedTote.filter(row=>row.kind==='inspect-tag').length,1);
});

test('消息保持资料顺序并原样送达本机接收端', async t => {
  const received = [];
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    received.push(JSON.parse(Buffer.concat(chunks).toString('utf8')));
    response.writeHead(204).end();
  });
  t.after(() => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await send(file, stream, 'http://127.0.0.1:' + server.address().port + '/packets');
  assert.deepEqual(received, input[stream].map(record => ({ stream, record })));
});

test('未公布的数据流会给出错误', async () => {
  await assert.rejects(packets(file, 'toString'), /对象数组/);
});
