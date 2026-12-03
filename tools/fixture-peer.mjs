import { readFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

function reply(socket, value) {
  socket.write(JSON.stringify(value) + '\n');
}

export function fixturePeer(input, report) {
  return createServer(socket => {
    const lines = createInterface({ input: socket, crlfDelay: Infinity });
    socket.on('error', () => lines.close());
    lines.on('line', line => {
      let request;
      try {
        request = JSON.parse(line);
      } catch {
        reply(socket, { error: 'invalid-json' });
        return;
      }
      if (!request || typeof request !== 'object' || Array.isArray(request)) {
        reply(socket, { error: 'invalid-request' });
        return;
      }
      if (request.op === 'command' && typeof request.id === 'string' && request.id && Object.hasOwn(request, 'data')) {
        report({ kind: 'received-command', id: request.id, data: request.data });
        reply(socket, { kind: 'transport-ack', id: request.id });
        return;
      }
      const records = typeof request.stream === 'string' && Object.hasOwn(input, request.stream) && input[request.stream];
      const { offset, limit } = request;
      if (request.op !== 'poll' || !Array.isArray(records) || !Number.isSafeInteger(offset) ||
          offset < 0 || offset > records.length || !Number.isSafeInteger(limit) || limit < 1 || limit > 1000) {
        reply(socket, { error: 'invalid-poll' });
        return;
      }
      const end = Math.min(offset + limit, records.length);
      for (let cursor = offset; cursor < end; cursor++) {
        reply(socket, { kind: 'input', stream: request.stream, offset: cursor, record: records[cursor] });
      }
      reply(socket, { kind: 'end', next: end, complete: end === records.length });
    });
  });
}

async function main() {
  const [file, rawPort = '0'] = process.argv.slice(2);
  const port = Number(rawPort);
  if (!file || !Number.isInteger(port) || port < 0 || port > 65535) throw new Error('请提供资料路径与有效本地端口');
  const input = JSON.parse(await readFile(file, 'utf8'));
  const peer = fixturePeer(input, value => console.log(JSON.stringify(value)));
  peer.on('error', error => {
    console.error(error.message);
    process.exitCode = 1;
  });
  peer.listen(port, '127.0.0.1', () => console.log(JSON.stringify({ port: peer.address().port })));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}

