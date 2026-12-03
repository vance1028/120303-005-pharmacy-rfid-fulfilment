import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

export async function packets(path, stream) {
  const data = JSON.parse(await readFile(path, 'utf8'));
  const records = Object.hasOwn(data, stream) && data[stream];
  if (!Array.isArray(records) || records.some(record => !record || typeof record !== 'object' || Array.isArray(record))) {
    throw new Error('该数据流须为对象数组');
  }
  return records.map(record => ({ stream, record }));
}

export async function send(path, stream, endpoint) {
  const url = new URL(endpoint);
  if (!['http:', 'https:'].includes(url.protocol) || !['127.0.0.1', '[::1]', 'localhost'].includes(url.hostname)) {
    throw new Error('联调地址须为本机 HTTP 服务');
  }
  for (const packet of await packets(path, stream)) {
    const result = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(packet),
      redirect: 'error',
      signal: AbortSignal.timeout(5000),
    });
    await result.arrayBuffer();
    if (!result.ok) throw new Error('接收端返回 HTTP ' + result.status);
  }
}

async function main() {
  const [action, path, stream, endpoint, ...unused] = process.argv.slice(2);
  if (!path || !stream || unused.length) throw new Error('需要提供资料文件与流名');
  if (action === 'show' && !endpoint) {
    for (const packet of await packets(path, stream)) console.log(JSON.stringify(packet));
    return;
  }
  if (action === 'send' && endpoint) {
    await send(path, stream, endpoint);
    return;
  }
  throw new Error('请选择 show，或选择 send 并提供本机接收地址');
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
