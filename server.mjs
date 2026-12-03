#!/usr/bin/env node
// 药房智能货架履约服务入口。
// 用法：
//   node server.mjs [--input inputs.json] [--port 8787] [--host 127.0.0.1]
// 环境：
//   PORT / HOST / INPUTS_FILE
//   DEVICE_PEERS='[{"name":"reader","role":"reader","host":"127.0.0.1","port":1234,"streams":["observations"]}]'
// 启动后向 stdout 打印一行 {"kind":"server-ready","port":...} 供联调脚本解析。

import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { Store } from './src/store.mjs';
import { createApiServer, DeviceHub } from './src/http-server.mjs';

function parseArgs(argv) {
  const args = { input: process.env.INPUTS_FILE ?? new URL('./inputs.json', import.meta.url).pathname,
    port: Number(process.env.PORT ?? 8787), host: process.env.HOST ?? '127.0.0.1' };
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--input') args.input = argv[++i];
    else if (a === '--port') args.port = Number(argv[++i]);
    else if (a === '--host') args.host = argv[++i];
  }
  return args;
}

export async function startServer({ inputPath, port = 8787, host = '127.0.0.1', devicePeers = null } = {}) {
  const file = inputPath ?? parseArgs(process.argv).input;
  const data = JSON.parse(await readFile(file, 'utf8'));
  const store = new Store();
  store.loadSeed(data, { source: file });
  const hub = new DeviceHub(store);
  const { server } = createApiServer(store, { deviceHub: hub });

  const peers = devicePeers ?? (process.env.DEVICE_PEERS ? JSON.parse(process.env.DEVICE_PEERS) : []);
  for (const spec of peers) {
    try { hub.connect(spec); } catch (err) { console.error('[device-peer]', spec.name ?? spec.port, err.message); }
  }

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });
  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;
  const ready = { kind: 'server-ready', host, port: actualPort, url: `http://${host}:${actualPort}` };
  process.stdout.write(JSON.stringify(ready) + '\n');

  const shutdown = async () => {
    hub.close();
    await new Promise(r => server.close(r));
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  return { store, server, hub, port: actualPort, host };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const args = parseArgs(process.argv);
  startServer(args).catch(err => { console.error(err); process.exitCode = 1; });
}
