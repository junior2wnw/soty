import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { lstat, open, readdir, realpath } from 'node:fs/promises';
import { extname, join, resolve } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { constants, createBrotliCompress, createBrotliDecompress } from 'node:zlib';
import { LIMITS } from '../../modules/apps/server/protocol.mjs';

const MIME = {
  '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8',
  '.wasm': 'application/wasm', '.json': 'application/json',
  '.png': 'image/png', '.jpg': 'image/jpeg', '.webp': 'image/webp',
  '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.woff2': 'font/woff2',
  '.ogg': 'audio/ogg', '.mp4': 'video/mp4'
};

function sameFile(a, b) {
  return b.isFile() && a.dev === b.dev && a.ino === b.ino && a.size === b.size
    && a.mtimeNs === b.mtimeNs && a.ctimeNs === b.ctimeNs;
}

async function fingerprint(file, decoder, maximum = Infinity) {
  const hash = createHash('sha256');
  let size = 0;
  await pipeline(createReadStream(file), ...(decoder ? [decoder] : []), async chunks => {
    for await (const chunk of chunks) {
      size += chunk.length;
      assert.ok(size <= maximum, 'Brotli expands beyond the original file');
      hash.update(chunk);
    }
  });
  return hash.digest('hex');
}

function acceptsBrotli(value = '') {
  return value.split(',').some(item => {
    const [encoding, parameter] = item.trim().toLowerCase().split(/\s*;\s*/);
    if (encoding !== 'br') return false;
    return parameter === undefined || /^q=(?:1(?:\.0{0,3})?|0\.\d{1,3})$/.test(parameter)
      && Number(parameter.slice(2)) > 0;
  });
}

function byteRange(header, size) {
  const match = /^bytes=(\d*)-(\d*)$/.exec(header);
  if (!match || (!match[1] && !match[2]) || !size) return null;
  const suffix = !match[1], first = Number(match[1]), last = Number(match[2]);
  if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last)) return null;
  const start = suffix ? Math.max(0, size - last) : first;
  const end = suffix || !match[2] ? size - 1 : Math.min(last, size - 1);
  return start <= end ? { start, end } : null;
}

export async function pinPackage(directory, scratch) {
  const root = await realpath(directory);
  const files = new Map();

  async function collect(dir, prefix = '') {
    for (const entry of await readdir(dir, { withFileTypes: true })) {
      const route = prefix + '/' + entry.name;
      const path = join(dir, entry.name);
      assert.ok(!entry.isSymbolicLink() && await realpath(path) === resolve(path),
        'The package must contain regular files and directories only');
      if (entry.isDirectory()) {
        await collect(path, route);
        continue;
      }
      assert.ok(entry.isFile(), 'The package must contain regular files only');
      const stat = await lstat(path, { bigint: true });
      const digest = await fingerprint(path);
      assert.ok(sameFile(stat, await lstat(path, { bigint: true })), 'Package changed while it was pinned');
      files.set(route, { path, stat, digest });
    }
  }

  await collect(root);
  assert.ok(files.get('/index.html')?.stat.size > 0n, 'Package must contain a nonempty index.html');
  const manifest = createHash('sha256');
  for (const route of [...files.keys()].sort()) {
    const file = files.get(route);
    manifest.update(JSON.stringify([route, file.stat.size.toString(), file.digest]) + '\n');
  }
  const manifestSha256 = manifest.digest('hex');
  const generated = new Map();
  const wasm = [];
  for (const [route, file] of files) {
    if (!route.endsWith('.wasm') && !files.has(route + '.br')) continue;
    let packed = files.get(route + '.br') ?? generated.get(file.digest);
    if (!packed) {
      const path = join(scratch, file.digest + '.br');
      await pipeline(createReadStream(file.path), createBrotliCompress({
        params: { [constants.BROTLI_PARAM_QUALITY]: 5 }
      }), createWriteStream(path));
      packed = { path, stat: await lstat(path, { bigint: true }), digest: await fingerprint(path) };
      generated.set(file.digest, packed);
    }
    assert.equal(await fingerprint(packed.path, createBrotliDecompress(), Number(file.stat.size)), file.digest,
      'Brotli sidecar differs from ' + route);
    assert.ok(sameFile(file.stat, await lstat(file.path, { bigint: true }))
      && sameFile(packed.stat, await lstat(packed.path, { bigint: true })), 'Package changed while Brotli was pinned');
    file.packed = packed;
    if (route.endsWith('.wasm')) wasm.push({
      path: route, sha256: file.digest, rawBytes: Number(file.stat.size), brBytes: Number(packed.stat.size),
      fitsRelayAsBrotli: packed.stat.size <= BigInt(LIMITS.responseBytes)
    });
  }

  async function handle(req, res) {
    if (!['GET', 'HEAD'].includes(req.method)) return res.writeHead(405, { Allow: 'GET, HEAD' }).end();
    const url = new URL(req.url, 'http://localhost');
    // Unreal joins its project root and IoStore paths with one extra slash.
    const pak = /^\/SouthGates\/\/Content\/Paks\/([\w.-]+\.(?:utoc|ucas|pak))$/.exec(url.pathname);
    const route = pak ? '/SouthGates/Content/Paks/' + pak[1] : decodeURIComponent(url.pathname);
    const file = files.get(route);
    if (!file || route.endsWith('.br')) return res.writeHead(404).end();
    const rawSize = Number(file.stat.size);
    const rawTag = '"' + file.digest + '"';
    const useRange = req.headers.range && (!req.headers['if-range'] || req.headers['if-range'] === rawTag);
    const range = useRange ? byteRange(req.headers.range, rawSize) : null;
    const headers = {
      'Content-Type': MIME[extname(route).toLowerCase()] || 'application/octet-stream',
      'Accept-Ranges': 'bytes', 'Vary': 'Accept-Encoding',
      'Content-Security-Policy': "default-src 'self'; script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'; worker-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:",
      'Cache-Control': 'no-store'
    };
    if (useRange && !range) return res.writeHead(416, { ...headers, 'Content-Range': 'bytes */' + rawSize }).end();
    const encoded = !range && file.packed && acceptsBrotli(req.headers['accept-encoding']);
    const selected = encoded ? file.packed : file;
    const length = range ? range.end - range.start + 1 : Number(selected.stat.size);
    if (length > LIMITS.responseBytes) return res.writeHead(413, { 'Content-Type': 'text/plain; charset=utf-8' })
      .end('Response exceeds the Soty relay limit of 64 MiB. Request smaller byte ranges.');
    let fileHandle;
    try {
      if (await realpath(file.path) !== file.path || !sameFile(file.stat, await lstat(file.path, { bigint: true }))) {
        return res.writeHead(409).end('Package changed. Restart the stand with a finished release.');
      }
      fileHandle = await open(selected.path, 'r');
      if (await realpath(selected.path) !== selected.path || !sameFile(selected.stat, await fileHandle.stat({ bigint: true }))) {
        return res.writeHead(409).end('Package changed. Restart the stand with a finished release.');
      }
      headers.ETag = '"' + selected.digest + '"';
      headers['Content-Length'] = length;
      if (range) headers['Content-Range'] = 'bytes ' + range.start + '-' + range.end + '/' + rawSize;
      if (encoded) headers['Content-Encoding'] = 'br';
      res.writeHead(range ? 206 : 200, headers);
      if (req.method === 'HEAD' || !length) return res.end();
      await pipeline(fileHandle.createReadStream(range || {}), res);
    } finally {
      await fileHandle?.close();
    }
  }

  return {
    manifestSha256, fileCount: files.size, wasm,
    source(req, res) {
      void handle(req, res).catch(error => {
        if (res.destroyed || res.headersSent) return res.destroy();
        const status = error instanceof URIError ? 400 : error.code === 'ENOENT' ? 409 : 500;
        res.writeHead(status).end();
      });
    }
  };
}
