import { openSync, closeSync, fstatSync, readSync, constants } from 'node:fs';
import path from 'node:path';
import { TextDecoder } from 'node:util';
import { forcedLegacyMode } from './universal-mode.js';
import { parseContractJson } from '../modules/app-contract/json.mjs';
import { captureRuntimeExecutionPolicy } from '../modules/apps/server/runtime-execution-policy.mjs';

export const runtimeExecutionPolicyPath = '/run/connect-releases/app-execution-policy.json';
const runtimeExecutionPolicyV2Path = '/run/connect-releases/app-execution-policy.v2.json';
const runtimeLocalRangePath = '/run/connect-releases/app-local-range.v1.json';

const invalid = () => { throw Object.assign(new Error('universal_configuration_invalid'), { code: 'universal_configuration_invalid' }); };
const check = value => { if (!value) invalid(); };
const field = (env, name) => { const value = env[name]; check(value === undefined || typeof value === 'string'); return value ?? ''; };
export function validateHumanIdentityRenewalLimits(value) {
  if (value === undefined) return undefined;
  check(value && typeof value === 'object' && !Array.isArray(value) && [Object.prototype, null].includes(Object.getPrototypeOf(value)));
  const properties = Object.getOwnPropertyDescriptors(value);
  check(Reflect.ownKeys(properties).length === 2 && ['activeFamilies', 'familiesPerAccount'].every(name => properties[name]?.enumerable && 'value' in properties[name]));
  const activeFamilies = properties.activeFamilies.value, familiesPerAccount = properties.familiesPerAccount.value;
  check(Number.isSafeInteger(activeFamilies) && activeFamilies >= 1 && activeFamilies <= 4096
    && Number.isSafeInteger(familiesPerAccount) && familiesPerAccount >= 1 && familiesPerAccount <= activeFamilies);
  return Object.freeze({ activeFamilies, familiesPerAccount });
}
function fileValue(filename, maximum, { optional = false, parse = JSON.parse } = {}) {
  check(path.isAbsolute(filename) && filename.length <= 4096 && !filename.includes('\0'));
  let fd;
  const bytes = Buffer.alloc(maximum + 1);
  try {
    fd = openSync(filename, constants.O_RDONLY | (constants.O_NONBLOCK || 0));
    const stat = fstatSync(fd); check(stat.isFile() && stat.size > 0 && stat.size <= maximum);
    let used = 0;
    while (used < bytes.length) { const count = readSync(fd, bytes, used, bytes.length - used, used); if (!count) break; used += count; }
    check(used > 0 && used <= maximum);
    const value = parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes.subarray(0, used)));
    check(value && typeof value === 'object' && !Array.isArray(value)); return value;
  } catch (error) {
    if (optional && fd === undefined && error?.code === 'ENOENT') return undefined;
    invalid();
  }
  finally { bytes.fill(0); if (fd !== undefined) closeSync(fd); }
}
function humanSecrets(filename) {
  const value = fileValue(filename, 65536), names = ['clients', 'jwks', 'cookieKeys', 'artifactKey', 'artifactKeyId'];
  check(names.every(name => Object.hasOwn(value, name)) && Object.keys(value).every(name => names.includes(name) || ['renewal', 'deviceConsent', 'renewalLimits'].includes(name)));
  check(typeof value.artifactKey === 'string' && /^[A-Za-z0-9_-]{43}$/u.test(value.artifactKey));
  const key = Buffer.from(value.artifactKey, 'base64url'); check(key.length === 32 && key.toString('base64url') === value.artifactKey);
  return { profile: { clients: value.clients, jwks: value.jwks, cookieKeys: value.cookieKeys, artifactKey: key, artifactKeyId: value.artifactKeyId,
    ...(Object.hasOwn(value, 'renewal') ? { renewal: value.renewal } : {}),
    ...(Object.hasOwn(value, 'deviceConsent') ? { deviceConsent: value.deviceConsent } : {}) },
    renewalLimits: validateHumanIdentityRenewalLimits(value.renewalLimits) };
}

function readLocalRangeConfiguration(filename) {
  try {
    const value = fileValue(filename, 8192, {optional:true,parse:parseContractJson});
    if (!value) return undefined;
    const {schema, appId, policyEpoch, target, path: requestPath, bytes, sha256} = value;
    check(schema === 'soty.app-local-range.v1'
      && Object.keys(value).sort().join(',') === 'appId,bytes,path,policyEpoch,schema,sha256,target'
      && typeof sha256 === 'string' && /^[a-f0-9]{64}$/u.test(sha256));
    return {appId, policyEpoch, target, path:requestPath, bytes, sha256,
      file:path.join(path.dirname(filename), 'range-assets', sha256 + '.ucas')};
  } catch {
    process.emitWarning('Optional local Range configuration is invalid. Ordinary relay remains available.',
      {code:'SOTY_LOCAL_RANGE_CONFIG_INVALID'});
    return undefined;
  }
}

/** Private process-entry inputs only. No environment enumeration, automatic
 * client registration, secret generation or configuration/status publication. */
export function loadUniversalConfiguration(env = process.env, { legacyMode = forcedLegacyMode,
  executionPolicyDefaultFile = runtimeExecutionPolicyPath,
  executionPolicyV2File = executionPolicyDefaultFile === runtimeExecutionPolicyPath ? runtimeExecutionPolicyV2Path : undefined,
  localRangeConfigFile = runtimeLocalRangePath } = {}) {
  try {
    check(typeof legacyMode === 'boolean');
    if (legacyMode || field(env, 'SOTY_UNIVERSAL_APPS_ENABLED') === 'false') return {};
    const flag = field(env, 'SOTY_HUMAN_IDENTITY_ENABLED'); check(['', '0', '1'].includes(flag));
    const issuer = field(env, 'SOTY_HUMAN_IDENTITY_ISSUER'), filename = field(env, 'SOTY_HUMAN_IDENTITY_KEYS_FILE');
    check(issuer.length <= 1024 && (flag !== '1' || issuer && filename) && (issuer || !filename));
    const deviceConsentMigration = field(env, 'SOTY_HUMAN_DEVICE_CONSENT_MIGRATION');
    check(['', '0', '1'].includes(deviceConsentMigration) && (deviceConsentMigration !== '1' || flag === '1'));
    const human = flag === '1' ? humanSecrets(filename) : undefined;
    const reviews = field(env, 'SOTY_REVIEWS_BINDINGS_FILE');
    const selectedFile=field(env,'SOTY_SELECTED_EMBED_REGISTRY_FILE'),selectedMigration=field(env,'SOTY_SELECTED_EMBED_MIGRATION');
    const selectedResourceMigration=field(env,'SOTY_SELECTED_RESOURCE_MIGRATION');
    const frameContinuityMigration=field(env,'SOTY_APPS_FRAME_CONTINUITY_MIGRATION');
    check(['','0','1'].includes(selectedMigration));
    check(['','0','1'].includes(selectedResourceMigration));
    check(['','0','1'].includes(frameContinuityMigration));
    let selected;
    if(selectedFile){selected=fileValue(selectedFile,131072);check(selected.schema==='soty.selected-embed-registry.v1'&&Array.isArray(selected.profiles)
      &&Object.keys(selected).every(key=>['schema','profiles'].includes(key)));}
    const executionPolicyFile = field(env, 'SOTY_APP_EXECUTION_POLICY_FILE');
    const readPolicy = (file, optional) => fileValue(file, 65536, { optional, parse: parseContractJson });
    const v2 = !executionPolicyFile && executionPolicyV2File ? readPolicy(executionPolicyV2File, true) : undefined;
    if (v2 !== undefined) check(v2.schema === 'soty.app-execution-policy.v2');
    const executionPolicy = v2 ?? readPolicy(executionPolicyFile || executionPolicyDefaultFile, !executionPolicyFile);
    const runtimeExecutionPolicy = executionPolicy === undefined ? undefined : captureRuntimeExecutionPolicy(executionPolicy);
    const localRangeAsset = readLocalRangeConfiguration(localRangeConfigFile);
    return {
      ...(issuer ? { humanIdentity: { enabled: flag === '1', issuer, registryId: 'soty', environmentId: 'production',
        ...(human ? human.profile : {}) } } : {}),
      ...(human?.renewalLimits ? { humanIdentityRenewalLimits: human.renewalLimits } : {}),
      ...(deviceConsentMigration === '1' ? { humanIdentityDeviceConsentMigration: true } : {}),
      ...(reviews ? { reviewsConfiguration: fileValue(reviews, 65536) } : {}),
      ...(selected?{scopedEmbedProfiles:selected.profiles,scopedEmbedRegistryConfigured:true}:{}),
      ...(selectedMigration==='1'?{allowScopedEmbedMigration:true}:{}),
      ...(selectedResourceMigration==='1'?{allowSelectedResourceMigration:true}:{}),
      ...(frameContinuityMigration==='1'?{allowFrameContinuityMigration:true}:{}),
      ...(runtimeExecutionPolicy ? { runtimeExecutionPolicy } : {}),
      ...(localRangeAsset ? { localRangeAsset } : {}),
    };
  } catch { invalid(); }
}
