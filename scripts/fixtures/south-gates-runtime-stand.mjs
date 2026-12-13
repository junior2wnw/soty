import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';
import { brotliCompressSync, brotliDecompressSync } from 'node:zlib';
import WebSocket from 'ws';
import { createAppsService } from '../../modules/apps/server/index.mjs';
import { LIMITS } from '../../modules/apps/server/protocol.mjs';
import { createLocalAppsRuntime } from '../agent-modules/local-apps.mjs';
import { pinPackage } from './south-gates-package-source.mjs';

const [tools, chrome, output, mode, packageDirectory] = process.argv.slice(2);
const packageMode = mode === '--package', verifyPackage = mode === '--verify-package';
assert.equal(Boolean(packageDirectory), packageMode || verifyPackage, 'Pass a directory with --package or --verify-package');
const owner = { accountId: 'unreal_stand_owner', deviceId: 'unreal_stand_device' };
const outsider = { accountId: 'unreal_stand_other', deviceId: 'unreal_stand_other_device' };
const identity = { linkId: 'unreal_stand_link', hostDeviceId: 'unreal_stand_host', connectorId: 'unreal_stand_connector' };
const secret = () => randomBytes(32).toString('base64url');
const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const token = secret(), servers = [];
const folder = await mkdtemp(join(tmpdir(), 'soty-unreal-stand-'));
const wasm = Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]);
const data = Buffer.alloc(packageMode ? 0 : LIMITS.responseBytes + 65536);
for (let i = 0; i < data.length; i++) data[i] = (i + (i >>> 16)) % 251;
const compressed = packageMode || verifyPackage ? null
  : new Map([['/probe.wasm', brotliCompressSync(wasm)], ['/asset.data', brotliCompressSync(data)]]);
let service, runtime, browser, app, control, act;

async function listen(handler, port = 0) {
  const server = createServer(handler);
  server.on('error', () => {});
  servers.push(server);
  await new Promise((done, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', done);
  });
  return server;
}

async function until(predicate) {
  const deadline = Date.now() + 7000;
  while (!predicate()) {
    assert.ok(Date.now() < deadline, 'Fixture connector must be ready');
    await pause(20);
  }
}

async function measure() {
  const result = { isolated: crossOriginIsolated, wasm: false, worker: false, sharedRoundTrip: false };
  try { await WebAssembly.instantiateStreaming(fetch('/probe.wasm')); result.wasm = true; }
  catch (e) { result.wasmError = e.name; }
  try {
    const worker = new Worker('/worker.js');
    try {
      const sab = result.isolated ? new SharedArrayBuffer(4) : null;
      result.workerIsolated = await new Promise((done, fail) => {
        const timer = setTimeout(() => fail(new Error('timeout')), 2500);
        worker.onmessage = ev => { clearTimeout(timer); done(ev.data); };
        worker.onerror = ev => { clearTimeout(timer); ev.preventDefault(); fail(new Error('blocked')); };
        worker.postMessage(sab);
      });
      result.sharedRoundTrip = !!sab && Atomics.load(new Int32Array(sab), 0) === 41;
      result.worker = true;
    } finally { worker.terminate(); }
  } catch {}
  if (result.isolated && 'serviceWorker' in navigator) {
    try { await navigator.serviceWorker.register('/persistent.js'); result.serviceWorkerDenied = false; }
    catch { result.serviceWorkerDenied = true; }
  }
  document.body.textContent = JSON.stringify(result);
  document.body.dataset.done = 'yes';
}

function source(req, res) {
  res.setHeader('Content-Security-Policy', "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; worker-src 'self'");
  if (req.url === '/') return res.writeHead(200, { 'Content-Type': 'text/html' })
    .end('<!doctype html><title>Unreal runtime probe</title><body>Проверка<script src="/probe.js"></script>');
  if (req.url === '/probe.js') return res.writeHead(200, { 'Content-Type': 'text/javascript' }).end('(' + measure.toString() + ')();');
  if (req.url === '/worker.js') return res.writeHead(200, { 'Content-Type': 'text/javascript' })
    .end('onmessage=e=>{if(e.data)Atomics.store(new Int32Array(e.data),0,41);postMessage(crossOriginIsolated)}');
  if (req.url === '/persistent.js') return res.writeHead(200, { 'Content-Type': 'text/javascript' }).end('');
  const bytes = req.url === '/probe.wasm' ? wasm : req.url === '/asset.data' ? data : null;
  if (!bytes) return res.writeHead(404).end();
  res.setHeader('Content-Type', bytes === wasm ? 'application/wasm' : 'application/octet-stream');
  res.setHeader('Accept-Ranges', 'bytes');
  res.setHeader('Vary', 'Accept-Encoding');
  if (req.headers.range) {
    const match = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
    const start = Number(match?.[1]), end = Number(match?.[2]);
    if (!match || start > end || end >= bytes.length) return res.writeHead(416, { 'Content-Range': 'bytes */' + bytes.length }).end();
    return res.writeHead(206, { 'Content-Range': 'bytes ' + start + '-' + end + '/' + bytes.length })
      .end(bytes.subarray(start, end + 1));
  }
  if (compressed && req.headers['accept-encoding']?.includes('br')) {
    return res.writeHead(200, { 'Content-Encoding': 'br' }).end(compressed.get(req.url));
  }
  return res.writeHead(200).end(bytes);
}

function transfer(origin, path, headers = {}, expectCutoff = false) {
  return new Promise((done, reject) => {
    const req = request({ host:'127.0.0.1', port:new URL(origin).port, path,
      headers:{ ...headers, Host:new URL(origin).host } }, res => {
      let size = 0;
      const chunks = [];
      res.on('data', chunk => { size += chunk.length; if (!expectCutoff) chunks.push(chunk); });
      const finish = () => done({ status:res.statusCode, headers:res.headers, size, complete:res.complete, bytes:Buffer.concat(chunks) });
      res.once('close', finish);
      res.on('error', () => {});
    });
    req.setTimeout(30000, () => req.destroy(new Error('transfer timeout')));
    req.on('error', reject);
    req.end();
  });
}

try {
  const pinned = packageDirectory ? await pinPackage(packageDirectory, folder) : null;
  const upstream = await listen(pinned?.source ?? source), comparison = packageMode ? null : await listen(source);
  const gateway = await listen((req, res) => {
    if (req.headers.host === 'localhost:' + gateway.address().port) {
      if (req.url !== '/' || !app) return res.writeHead(404).end();
      const urls = [app, control].filter(Boolean).map(item => act('apps.launch', { appId:item.id }).launchUrl);
      const frameOrigins = urls.map(url => new URL(url).origin).join(' ');
      res.writeHead(200, { 'Content-Type':'text/html', 'Cache-Control':'no-store', 'Cross-Origin-Opener-Policy':'same-origin',
        'Content-Security-Policy':"default-src 'self'; " + (packageMode ? "style-src 'unsafe-inline'; " : '') + "frame-src " + frameOrigins });
      if (packageMode) {
        res.end('<!doctype html><meta charset="utf-8"><title>Соты · Южные ворота Shipping</title>' +
          '<body style="margin:0"><iframe title="Южные ворота Shipping" name="app0" class="shipping" ' +
          'style="position:fixed;inset:0;width:100%;height:100%;border:0" allow="fullscreen" ' +
          'sandbox="allow-scripts allow-forms allow-same-origin allow-downloads allow-pointer-lock" referrerpolicy="no-referrer" src="' + urls[0] + '"></iframe>');
        return;
      }
      res.end('<!doctype html><meta charset="utf-8"><title>Соты · стенд Unreal</title><h1>Соты · стенд Unreal</h1>' +
        urls.map((url, i) => '<h2>' + (i ? 'Контроль' : 'Проверка Unreal') + '</h2><iframe name="app' + i +
          '" width="680" height="110" sandbox="allow-scripts allow-forms allow-same-origin allow-downloads allow-pointer-lock" src="' + url + '"></iframe>').join(''));
      return;
    }
    if (!service.handleRequest(req,res)) res.writeHead(404).end();
  }, process.env.SOTY_UNREAL_STAND_PORT ? Number(process.env.SOTY_UNREAL_STAND_PORT) : 0);
  gateway.on('upgrade', (req, socket, head) => { if (!service.handleUpgrade(req,socket,head)) socket.destroy(); });
  const port = gateway.address().port, shell = 'http://localhost:' + port;
  const options = { databasePath:join(folder,'apps.sqlite'), shellOrigins:[shell], namedAppZone:'http://named.localhost:' + port,
    appOriginTemplate:'http://{appId}.apps.localhost:' + port,
    actorActive: a => [owner, outsider].some(user => a?.accountId === user.accountId && a?.deviceId === user.deviceId),
    authenticateConnector: async a => a.token === token && a.linkId === identity.linkId && a.connectorId === identity.connectorId && a.deviceId === identity.hostDeviceId };

  async function start(admissions) {
    runtime?.stop(); service?.close();
    service = createAppsService({ ...options, runtimeExecutionPolicy:{ schema:'soty.app-execution-policy.v2', admissions } });
    runtime = createLocalAppsRuntime({ randomSecret:secret, digest:sha,
      createWebSocket:url => new WebSocket(url), httpRequest:request,
      encodeBase64:b => Buffer.from(b).toString('base64'), decodeBase64:t => Buffer.from(t,'base64') },
    { serverUrl:'http://127.0.0.1:' + port, identity, token });
    runtime.start();
    await until(() => runtime.status().connected);
    act = (op,args) => service.execute({ op,args,actor:owner });
    if (app) await until(() => act('apps.list').apps.filter(item => item.state === 'ready').length === (packageMode ? 1 : 2));
  }

  await start([]);
  const claim = await runtime.claim();
  act('apps.claim',{ hostDeviceId:identity.hostDeviceId, connectorId:identity.connectorId, claimCode:claim.claimCode });
  const register = (name, server, entryPath = '/') => act('apps.register',{ hostDeviceId:identity.hostDeviceId,
    connectorId:identity.connectorId, name, port:server.address().port, entryPath }).app;
  app = register('Unreal runtime',upstream,pinned ? '/index.html?blob=0' : '/');
  if (comparison) control = register('Control',comparison);
  await until(() => act('apps.list').apps.filter(item => item.state === 'ready').length === (packageMode ? 1 : 2));
  const publication = act('apps.publication.get',{ appId:app.id });
  const admission = { appId:app.id, policyEpoch:publication.policyEpoch,
    target:{ revision:publication.target.revision, digest:publication.target.digest, profile:publication.target.profile },
    capabilities:{ wasm:true, workers:'self', connectSrc:[], imgSrc:[], isolateDocument:true } };
  assert.throws(() => service.execute({ op:'apps.launch', args:{ appId:app.id }, actor:outsider }), /apps_access_denied/u);
  const registeredOrigin = new URL(act('apps.launch',{ appId:app.id }).launchUrl).origin;
  const packageReceipt = pinned ? {
    manifestSha256:pinned.manifestSha256, fileCount:pinned.fileCount, wasm:pinned.wasm,
    entryPath:'/index.html?blob=0', registeredOrigin
  } : undefined;
  if (packageMode) {
    const admissions = process.env.SOTY_UNREAL_NO_ADMISSION === '1' ? [] : [admission];
    await start(admissions);
    const receipt = { at:new Date().toISOString(), localShell:shell, ...packageReceipt,
      admission, admissionEnabled:admissions.length === 1, scope:'local package, live game not asserted' };
    await writeFile(output, JSON.stringify(receipt,null,2)+'\n');
    console.log(JSON.stringify(receipt,null,2));
    console.log('STAND ' + shell);
    await new Promise(done => { process.once('SIGINT',done); process.once('SIGTERM',done); });
  } else {
    const { chromium } = createRequire(resolve(tools, 'package.json'))('playwright-core');
    browser = await chromium.launch({ executablePath:chrome, headless:true });
    const result = { at:new Date().toISOString(), chrome:browser.version(), localShell:shell, ownerAccess:true, outsiderDenied:true,
      status:'in-progress', records:[], admittedFixture:admission, package:packageReceipt };
    for (const [stage, entries] of [['baseline',[]],['approved',[admission]],
      ['wrong-digest',[{ ...admission, target:{ ...admission.target, digest:'0'.repeat(64) } }]],['revoked',[]]]) {
      await start(entries);
      const page = await browser.newPage();
      try {
        await page.goto(shell);
        const runtimeFrame = page.frame({ name:'app0' }), controlFrame = page.frame({ name:'app1' });
        const read = async frame => {
          const body = frame.locator('body[data-done=yes]');
          await body.waitFor({ timeout:10000 });
          return JSON.parse(await body.innerText());
        };
        const [target, comparison] = await Promise.all([read(runtimeFrame),read(controlFrame)]);
        if (verifyPackage) assert.equal(new URL(runtimeFrame.url()).pathname + new URL(runtimeFrame.url()).search, '/index.html?blob=0');
        const enabled = stage === 'approved';
        assert.equal(await page.evaluate(() => crossOriginIsolated),false);
        for (const key of ['isolated','wasm','worker','sharedRoundTrip']) {
          assert.equal(target[key],enabled,stage + ' ' + key);
          assert.equal(comparison[key],false,stage + ' control ' + key);
        }
        if (enabled) {
          assert.equal(target.workerIsolated,true);
          assert.equal(target.serviceWorkerDenied,true);
          const cookie = (await page.context().cookies(runtimeFrame.url())).map(c => c.name + '=' + c.value).join('; ');
          assert.ok(cookie,'runtime browser session');
          const origin = new URL(runtimeFrame.url()).origin;
          const full = await transfer(origin,'/asset.data',{ cookie,'Accept-Encoding':'br' });
          assert.equal(full.status,200); assert.equal(full.headers['content-encoding'],'br');
          assert.equal(full.headers.vary,'Accept-Encoding'); assert.equal(full.complete,true);
          assert.equal(sha(brotliDecompressSync(full.bytes)),sha(data));
          const start = LIMITS.responseBytes - 32768, end = data.length - 1;
          const range = await transfer(origin,'/asset.data',{ cookie,'Accept-Encoding':'br',range:'bytes=' + start + '-' + end });
          assert.equal(range.status,206); assert.equal(range.headers['content-range'],'bytes ' + start + '-' + end + '/' + data.length);
          assert.equal(range.headers['content-encoding'],undefined); assert.equal(range.complete,true);
          assert.equal(sha(range.bytes),sha(data.subarray(start,end+1)));
          const oversized = await transfer(origin,'/asset.data',{ cookie },true);
          if (verifyPackage) assert.equal(oversized.status,413);
          else {
            assert.equal(oversized.complete,false);
            assert.ok(oversized.size > 0 && oversized.size <= LIMITS.responseBytes);
          }
          result.transport = { rawBytes:data.length, limit:LIMITS.responseBytes, brStatus:full.status, brBytes:full.size, brSha256:sha(full.bytes),
            decodedSha256:sha(data), rangeStatus:range.status, range:range.headers['content-range'], rangeBytes:range.size, rangeSha256:sha(range.bytes),
            oversizedStatus:oversized.status, oversizedCutoffBytes:oversized.size };
        }
        result.records.push({ stage, target, control:comparison, parentIsolated:false });
        if (stage === 'approved') await page.screenshot({ path:output.replace(/\.json$/,'.png') });
        console.log(JSON.stringify(result.records.at(-1)));
      } finally { await page.close(); }
    }
    result.status = 'passed';
    await writeFile(output,JSON.stringify(result,null,2)+'\n');
    if (mode === '--serve') {
      await browser.close(); browser = undefined;
      await start([admission]);
      console.log('STAND ' + shell);
      await new Promise(done => { process.once('SIGINT',done); process.once('SIGTERM',done); });
    }
  }
} finally {
  await browser?.close(); runtime?.stop(); service?.close();
  for (const server of servers) { server.closeAllConnections(); await new Promise(done => server.close(done)); }
  await rm(folder,{ recursive:true, force:true });
}
