import {createHash} from 'node:crypto';
import {closeSync, constants, fstatSync, openSync, readSync, realpathSync} from 'node:fs';
import {open, realpath} from 'node:fs/promises';
import {isAbsolute, resolve} from 'node:path';
import {assertApps, LIMITS} from './protocol.mjs';

const digest = value => typeof value === 'string' && /^[a-f0-9]{64}$/u.test(value);
const positive = value => Number.isSafeInteger(value) && value > 0;
const flags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0);
const stamp = stat => [stat.dev, stat.ino, stat.size, stat.mtimeNs, stat.ctimeNs, stat.mode].join(':');

// Operator input, never derived from an HTTP path or forwarded headers.
export function captureLocalRangeAsset(input) {
  if (input === undefined) return null;
  const {appId, policyEpoch, target, path, file, bytes, sha256} = input ?? {};
  assertApps(typeof appId === 'string' && /^app-[a-f0-9]{32}$/u.test(appId) && positive(policyEpoch)
    && positive(target?.revision) && digest(target?.digest) && target?.profile === 'soty.relay-restricted.v1'
    && typeof path === 'string' && /^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]+\.ucas$/u.test(path)
    && typeof file === 'string' && isAbsolute(file) && positive(bytes) && bytes <= 1024 ** 3 && digest(sha256), 'app_local_range_invalid', 503);
  const absolute = resolve(file);
  assertApps(realpathSync(absolute) === absolute, 'app_local_range_invalid', 503);
  const fd = openSync(absolute, flags);
  try {
    const initial = fstatSync(fd, {bigint:true});
    assertApps(initial.isFile() && initial.size === BigInt(bytes) && (initial.mode & 0o222n) === 0n,
      'app_local_range_invalid', 503);
    const hash = createHash('sha256'), buffer = Buffer.alloc(256 * 1024);
    for (let offset = 0; offset < bytes;) {
      const count = readSync(fd, buffer, 0, Math.min(buffer.length, bytes - offset), offset);
      assertApps(count > 0, 'app_local_range_invalid', 503);
      hash.update(buffer.subarray(0, count)); offset += count;
    }
    assertApps(hash.digest('hex') === sha256 && stamp(fstatSync(fd, {bigint:true})) === stamp(initial),
      'app_local_range_invalid', 503);
    return Object.freeze({appId, policyEpoch, revision:target.revision, digest:target.digest, profile:target.profile,
      path, ioStoreAlias:path.replace('/Content/Paks/', '//Content/Paks/'), file:absolute, bytes, stamp:stamp(initial)});
  } finally {
    closeSync(fd);
  }
}

export function localRangeRequest(asset, decision, req, path) {
  if (!asset || req.method !== 'GET' || (path !== asset.path && path !== asset.ioStoreAlias) || decision.accessBasis !== 'public'
    || decision.appId !== asset.appId || decision.policyEpoch !== asset.policyEpoch || decision.targetRevision !== asset.revision
    || decision.targetDigest !== asset.digest || decision.profile !== asset.profile) return null;
  if (req.headers['if-range'] !== undefined || req.headers['if-none-match'] !== undefined
    || req.headers['if-modified-since'] !== undefined || req.headers['if-match'] !== undefined
    || req.headers['if-unmodified-since'] !== undefined || req.headers['transfer-encoding'] !== undefined
    || req.headers['content-length'] && req.headers['content-length'] !== '0') return null;
  const match = /^bytes=(\d{1,15})-(\d{1,15})$/u.exec(req.headers.range ?? '');
  if (!match) return null;
  const start = Number(match[1]), end = Number(match[2]);
  return start <= end && end < asset.bytes && end - start + 1 <= LIMITS.responseBytes ? {start,end} : null;
}

export async function readLocalRange(asset, {start, end}, onReady, onChunk) {
  assertApps(await realpath(asset.file) === asset.file, 'app_local_range_changed', 503);
  const file = await open(asset.file, flags);
  try {
    const unchanged = async () => stamp(await file.stat({bigint:true})) === asset.stamp;
    assertApps(await unchanged(), 'app_local_range_changed', 503);
    onReady();
    const buffer = Buffer.alloc(Math.min(256 * 1024, end - start + 1));
    for (let offset = start; offset <= end;) {
      const {bytesRead} = await file.read(buffer, 0, Math.min(buffer.length, end - offset + 1), offset);
      assertApps(bytesRead > 0 && await unchanged(), 'app_local_range_changed', 503);
      await onChunk(buffer.subarray(0, bytesRead)); offset += bytesRead;
    }
  } finally {
    await file.close();
  }
}
