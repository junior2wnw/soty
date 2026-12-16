import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { createServer, request } from 'node:http';
import { mkdtemp, copyFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

test('shared workspace: first and repeated document navigation use the same registered entry', {
  skip: !process.env.SOTY_CADDY_BIN, timeout: 20000,
}, async t => {
  const dir = await mkdtemp(join(tmpdir(), 'soty-workspace-entry-'));
  const servers = [];
  let child;
  t.after(async () => {
    if (child?.exitCode === null && child.signalCode === null) {
      const stopped = new Promise(resolve => child.once('exit', resolve));
      child.kill('SIGTERM');
      await stopped;
    }
    await Promise.all(servers.filter(server => server.listening).map(server => new Promise(resolve => server.close(resolve))));
    assert.equal(dirname(resolve(dir)), resolve(tmpdir()));
    assert.ok(basename(dir).startsWith('soty-workspace-entry-'));
    await rm(dir, { recursive: true, force: true });
  });
  async function listen(handler) {
    const server = createServer(handler);
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    servers.push(server);
    return server;
  }
  let decision = 401, recoveries = 0, deliveries = 0;
  let launch = 'https://shell.example/#launch/first';
  const root = await listen((req, res) => {
    if (req.url === '/_soty/ingress-check') {
      res.writeHead(decision, { 'cache-control': 'no-store' }).end('original');
    } else if (req.url === '/embed') {
      recoveries++;
      res.writeHead(302, { location: launch, 'cache-control': 'no-store' }).end();
    } else res.writeHead(404).end();
  });
  const app = await listen((req, res) => { deliveries++; res.end(req.url); });
  const reserve = await listen();
  const port = reserve.address().port;
  await new Promise(resolve => reserve.close(resolve));
  for (const file of ['workspace-entry.caddy', 'workspace-navigation.caddy']) {
    await copyFile(new URL('./' + file, import.meta.url), join(dir, file));
  }
  await writeFile(join(dir, 'Caddyfile'), `{
  admin off
  auto_https off
}
http://127.0.0.1:${port} {
  bind 127.0.0.1
  route {
    handle {
      forward_auth 127.0.0.1:${root.address().port} {
        uri /_soty/ingress-check?
        import workspace-entry.caddy ${root.address().port}
      }
      import workspace-navigation.caddy ${root.address().port}
      reverse_proxy 127.0.0.1:${app.address().port}
    }
  }
}`);
  const binary = process.env.SOTY_CADDY_BIN;
  const options = { cwd: dir, windowsHide: true, env: { ...process.env, XDG_CONFIG_HOME: dir, XDG_DATA_HOME: dir } };
  const adapted = spawnSync(binary, ['adapt', '--config', 'Caddyfile'], options);
  assert.equal(adapted.status, 0, String(adapted.stderr));
  child = spawn(binary, ['run', '--config', 'Caddyfile'], { ...options, stdio: 'ignore' });
  const nav = { 'Sec-Fetch-Dest': 'document', 'Sec-Fetch-Mode': 'navigate', Accept: 'text/html' };
  const get = (path, headers = nav, method = 'GET') => new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port, path, headers, method }, res => {
      let body = '';
      res.on('data', chunk => { body += chunk; });
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body }));
    });
    req.on('error', reject).setTimeout(2500, () => req.destroy(new Error('timeout'))); req.end();
  });
  for (let i = 0; i < 60; i++) {
    try { await get('/ready', {}); break; }
    catch (error) { if (i === 59 || child.exitCode !== null) throw error; await delay(50); }
  }
  for (decision of [401, 403]) {
    launch = 'https://shell.example/#launch/current-' + decision;
    for (const path of ['/', '/embed']) {
      const result = await get(path);
      assert.equal(result.status, 302);
      assert.equal(result.headers.location, launch);
      assert.equal(result.headers['cache-control'], 'no-store');
      assert.equal(result.headers['set-cookie'], undefined);
    }
    for (const args of [
      ['/', {}], ['/', nav, 'HEAD'], ['/', nav, 'POST'], ['/', { ...nav, Accept: 'application/json' }],
      ['/', { ...nav, 'Sec-Fetch-Dest': 'iframe' }], ['/', { ...nav, 'Sec-Fetch-Mode': 'cors' }],
      ['/', { ...nav, Origin: 'https://other.example' }], ['/embed', { ...nav, 'X-Soty-Frame': 'opaque' }],
      ['/?native=1'], ['/?project=keep'], ['/embed?sotyFrame=keep'], ['/api/projects'], ['/api/embed/callback'], ['/_soty/session'],
    ]) {
      const result = await get(...args);
      assert.equal(result.status, decision, args[0]);
      assert.equal(result.headers.location, undefined);
      if (args[2] !== 'HEAD') assert.equal(result.body, 'original');
    }
  }
  decision = 503;
  assert.equal((await get('/')).status, 503);
  assert.equal(deliveries, 0);
  decision = 204;
  launch = 'https://shell.example/#launch/repeated';
  const page = await get('/');
  assert.equal(page.status, 200);
  assert.equal(page.headers['cache-control'], 'no-store');
  assert.equal(page.headers['referrer-policy'], 'no-referrer');
  assert.equal(page.headers['set-cookie'], undefined);
  const script = 'location.replace(location.hash ? "/?native=1" + location.hash : "/embed")';
  assert.equal(page.body, '<!doctype html><meta charset="utf-8"><script>' + script + '</script>');
  const digest = createHash('sha256').update(script).digest('base64');
  assert.ok(page.headers['content-security-policy'].includes("script-src 'sha256-" + digest + "'"));
  const entry = await get('/embed');
  assert.equal(entry.status, 302);
  assert.equal(entry.headers.location, launch);
  assert.equal(deliveries, 0);
  assert.equal(recoveries, 5);
  for (const args of [
    ['/?native=1'], ['/?project=keep'], ['/embed?sotyFrame=keep'], ['/api/projects'],
    ['/', {}], ['/', { ...nav, 'Sec-Fetch-Dest': 'iframe' }], ['/', nav, 'POST'],
  ]) {
    const result = await get(...args);
    assert.equal(result.status, 200);
    assert.equal(result.body, args[0]);
  }
  assert.equal(deliveries, 7);
  assert.equal(recoveries, 5);
});
