// Zero-dependency incremental builder for the deal inverted index in Cloudflare R2.
// Uses R2's S3-compatible API with AWS Signature Version 4 (Node.js 20+ built-ins only).
//
// Env vars:
//   R2_ACCOUNT_ID          (required)
//   R2_BUCKET              (required)
//   R2_ACCESS_KEY_ID       (required)
//   R2_SECRET_ACCESS_KEY   (required)
//   R2_KEYS                (required, JSON: { index, state, status, dealsPrefix })
//
// Usage:
//   node scripts/rebuild-deal-index.js [--full] [--dry-run] [--concurrency=16]

import { createHash, createHmac } from 'node:crypto';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  applyWarehousesWithThisDealBatch,
  formatWarehousesWithThisDeal,
} from '../src/deal-index.js';

export function parseR2Keys(raw) {
  let parsed;
  try {
    parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
  } catch {
    throw new Error('Invalid R2_KEYS JSON.');
  }
  const index = typeof parsed?.index === 'string' ? parsed.index.trim() : '';
  const state = typeof parsed?.state === 'string' ? parsed.state.trim() : '';
  const status = typeof parsed?.status === 'string' ? parsed.status.trim() : '';
  const dealsPrefix = typeof parsed?.dealsPrefix === 'string' ? parsed.dealsPrefix.trim() : '';
  if (!index || !state || !status || !dealsPrefix) {
    throw new Error('R2_KEYS must be a JSON object with non-empty strings: index, state, status, dealsPrefix.');
  }
  const normalizedPrefix = dealsPrefix.endsWith('/') ? dealsPrefix : `${dealsPrefix}/`;
  return {
    WAREHOUSES_WITH_DEAL: index,
    DEAL_INDEX_STATE: state,
    STATUS: status,
    dealFile: (fileName) => `${normalizedPrefix}${fileName}`,
  };
}

const EMPTY_SHA256 = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

function loadEnvFile(filePath) {
  if (!existsSync(filePath)) return;
  const text = readFileSync(filePath, 'utf8');
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eq = line.indexOf('=');
    if (eq === -1) continue;
    const key = line.slice(0, eq).trim();
    let val = line.slice(eq + 1).trim();
    if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
      val = val.slice(1, -1);
    }
    if (key && !(key in process.env)) {
      process.env[key] = val;
    }
  }
}

function encodeRFC3986(str) {
  return encodeURIComponent(str).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function encodeObjectKey(key) {
  return key.split('/').map(encodeRFC3986).join('/');
}

function sha256Hex(data) {
  return createHash('sha256').update(data).digest('hex');
}

function hmac(key, data) {
  return createHmac('sha256', key).update(data).digest();
}

export function createR2S3Client({
  accountId,
  bucket,
  accessKeyId,
  secretAccessKey,
  fetchImpl = fetch,
}) {
  const host = `${accountId}.r2.cloudflarestorage.com`;

  function signRequest({ method, canonicalUri, payloadHash = EMPTY_SHA256, extraHeaders = {} }) {
    const now = new Date();
    const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
    const dateStamp = amzDate.slice(0, 8);

    const canonicalHeaders =
      `host:${host}\n` +
      `x-amz-content-sha256:${payloadHash}\n` +
      `x-amz-date:${amzDate}\n`;
    const signedHeaders = 'host;x-amz-content-sha256;x-amz-date';

    const canonicalRequest = [
      method,
      canonicalUri,
      '',
      canonicalHeaders,
      signedHeaders,
      payloadHash,
    ].join('\n');

    const credentialScope = `${dateStamp}/auto/s3/aws4_request`;
    const stringToSign = [
      'AWS4-HMAC-SHA256',
      amzDate,
      credentialScope,
      sha256Hex(canonicalRequest),
    ].join('\n');

    const kDate = hmac(`AWS4${secretAccessKey}`, dateStamp);
    const kRegion = hmac(kDate, 'auto');
    const kService = hmac(kRegion, 's3');
    const kSigning = hmac(kService, 'aws4_request');
    const signature = createHmac('sha256', kSigning).update(stringToSign).digest('hex');

    const authorization =
      `AWS4-HMAC-SHA256 Credential=${accessKeyId}/${credentialScope}, ` +
      `SignedHeaders=${signedHeaders}, Signature=${signature}`;

    const url = `https://${host}${canonicalUri}`;
    const headers = {
      'x-amz-content-sha256': payloadHash,
      'x-amz-date': amzDate,
      Authorization: authorization,
      ...extraHeaders,
    };

    return { url, headers };
  }

  return {
    async getJson(key) {
      const canonicalUri = `/${encodeRFC3986(bucket)}/${encodeObjectKey(key)}`;
      const { url, headers } = signRequest({ method: 'GET', canonicalUri });
      const res = await fetchImpl(url, { method: 'GET', headers });
      if (res.status === 404) return null;
      if (!res.ok) {
        const body = await res.text();
        throw new Error(`R2 GET failed (${res.status}): ${body.slice(0, 300)}`);
      }
      return JSON.parse(await res.text());
    },

    async putText(key, body, { contentType = 'application/json; charset=utf-8', cacheControl = 'no-cache' } = {}) {
      const buf = Buffer.from(body, 'utf8');
      const canonicalUri = `/${encodeRFC3986(bucket)}/${encodeObjectKey(key)}`;
      const { url, headers } = signRequest({
        method: 'PUT',
        canonicalUri,
        payloadHash: sha256Hex(buf),
        extraHeaders: {
          'Content-Type': contentType,
          'Cache-Control': cacheControl,
          'Content-Length': String(buf.length),
        },
      });
      const res = await fetchImpl(url, { method: 'PUT', headers, body: buf });
      if (!res.ok) {
        const errText = await res.text();
        throw new Error(`R2 PUT failed (${res.status}): ${errText.slice(0, 300)}`);
      }
    },
  };
}

async function runPool(items, concurrency, fn) {
  let idx = 0;
  const results = new Array(items.length);
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (idx < items.length) {
      const i = idx++;
      results[i] = await fn(items[i], i);
    }
  });
  await Promise.all(workers);
  return results;
}

export async function rebuildDealIndex({
  r2,
  keys,
  full = false,
  dryRun = false,
  concurrency = 16,
  now = new Date(),
}) {
  const status = await r2.getJson(keys.STATUS);
  if (!status || !status.warehouses || typeof status.warehouses !== 'object') {
    throw new Error('Missing or invalid status object in R2');
  }

  const currentFiles = {};
  for (const [wid, entry] of Object.entries(status.warehouses)) {
    if (entry && typeof entry.file === 'string' && entry.file.trim()) {
      currentFiles[String(wid)] = entry.file.trim();
    }
  }
  const totalWarehouses = Object.keys(currentFiles).length;

  let existingIndex = null;
  let prevFiles = {};
  let mode = full ? 'full' : 'incremental';

  if (!full) {
    const [stateObj, indexObj] = await Promise.all([
      r2.getJson(keys.DEAL_INDEX_STATE),
      r2.getJson(keys.WAREHOUSES_WITH_DEAL),
    ]);
    if (
      stateObj &&
      stateObj.warehouses &&
      typeof stateObj.warehouses === 'object' &&
      indexObj &&
      Array.isArray(indexObj.items)
    ) {
      prevFiles = stateObj.warehouses;
      existingIndex = indexObj;
    } else {
      mode = 'full';
    }
  }

  const changedEntries = [];
  const removedWarehouseIds = new Set();

  if (mode === 'full') {
    for (const [wid, file] of Object.entries(currentFiles)) {
      changedEntries.push([wid, file]);
    }
  } else {
    for (const [wid, file] of Object.entries(currentFiles)) {
      if (prevFiles[wid] !== file) {
        changedEntries.push([wid, file]);
      }
    }
    for (const wid of Object.keys(prevFiles)) {
      if (!(wid in currentFiles)) {
        removedWarehouseIds.add(wid);
      }
    }
  }

  if (mode === 'incremental' && changedEntries.length === 0 && removedWarehouseIds.size === 0) {
    return {
      skipped: true,
      mode,
      totalWarehouses,
      fetchedWarehouses: 0,
      removedWarehouses: 0,
      totalItems: existingIndex.items.length,
    };
  }

  const fetchedWarehouseItems = new Map();
  const nextFiles = mode === 'full' ? {} : { ...prevFiles };
  for (const wid of removedWarehouseIds) {
    delete nextFiles[wid];
  }

  let failedFetches = 0;
  await runPool(changedEntries, concurrency, async ([wid, file]) => {
    const dealJson = await r2.getJson(keys.dealFile(file));
    if (!dealJson || !Array.isArray(dealJson.items)) {
      failedFetches++;
      return;
    }
    fetchedWarehouseItems.set(wid, dealJson.items);
    nextFiles[wid] = file;
  });

  const updatedIndex = applyWarehousesWithThisDealBatch(existingIndex, fetchedWarehouseItems, {
    now,
    totalWarehouses,
    removedWarehouseIds,
  });

  if (!dryRun) {
    const indexBody = formatWarehousesWithThisDeal(updatedIndex);
    const stateBody = JSON.stringify({
      updatedAt: updatedIndex.updatedAt,
      totalWarehouses,
      warehouses: nextFiles,
    });

    // Write index first, then state so a partial failure retries automatically next run
    await r2.putText(keys.WAREHOUSES_WITH_DEAL, indexBody);
    await r2.putText(keys.DEAL_INDEX_STATE, stateBody);
  }

  return {
    skipped: false,
    dryRun,
    mode,
    totalWarehouses,
    fetchedWarehouses: fetchedWarehouseItems.size,
    failedFetches,
    removedWarehouses: removedWarehouseIds.size,
    totalItems: updatedIndex.totalItems,
  };
}

// CLI entrypoint
const isMain =
  process.argv[1] &&
  realpathSync(resolve(process.argv[1])) === realpathSync(fileURLToPath(import.meta.url));
if (isMain) {
  const here = dirname(fileURLToPath(import.meta.url));
  const repoRoot = resolve(here, '..');
  loadEnvFile(join(repoRoot, '.env'));

  const args = process.argv.slice(2);
  const hasFlag = (name) => args.includes(`--${name}`);
  const getArg = (name, def = null) => {
    const prefix = `--${name}=`;
    const match = args.find((a) => a.startsWith(prefix));
    return match ? match.slice(prefix.length) : def;
  };

  if (hasFlag('help') || args.includes('-h')) {
    console.log(`Usage: node scripts/rebuild-deal-index.js [--full] [--dry-run] [--concurrency=16]

Required env vars:
  R2_ACCOUNT_ID
  R2_BUCKET
  R2_ACCESS_KEY_ID
  R2_SECRET_ACCESS_KEY
  R2_KEYS   (JSON: { index, state, status, dealsPrefix })`);
    process.exit(0);
  }

  const accountId = process.env.R2_ACCOUNT_ID || '';
  const bucket = process.env.R2_BUCKET || '';
  const accessKeyId = process.env.R2_ACCESS_KEY_ID || '';
  const secretAccessKey = process.env.R2_SECRET_ACCESS_KEY || '';
  const rawKeys = process.env.R2_KEYS || '';

  if (!accountId || !bucket || !accessKeyId || !secretAccessKey || !rawKeys) {
    console.error('Missing required R2 env vars (R2_ACCOUNT_ID, R2_BUCKET, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_KEYS).');
    process.exit(1);
  }

  const keys = parseR2Keys(rawKeys);
  const full = hasFlag('full');
  const dryRun = hasFlag('dry-run');
  const concurrency = Math.max(1, Number(getArg('concurrency', '16')) || 16);

  const startedAt = Date.now();
  const r2 = createR2S3Client({ accountId, bucket, accessKeyId, secretAccessKey });
  const result = await rebuildDealIndex({ r2, keys, full, dryRun, concurrency });
  const elapsedMs = Date.now() - startedAt;
  console.log(JSON.stringify({ ...result, elapsedMs }));
}
