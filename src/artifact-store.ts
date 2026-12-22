// File exports are versioned in private Artifacts Git repos. R2 holds runtime indexes and immutable
// exceptions above the documented 32 MB blob limit. Rotate each file's history before the 1 GB limit.
// @ts-ignore pako does not ship declarations
import { Deflate } from 'pako';
import { hex, putStream, remote } from './git.ts';
import type { Env } from './index.ts';
import { writeExportTrees, migrateExportTrees } from './export-trees.ts';
const LIMIT = 32_000_000, SHARD = 700_000_000, ZERO = '0'.repeat(40);
const enc = new TextEncoder();
const EXPORTED = /^(data|account|orgs|packages|app|lfs|history)\//;
const isExport = (key: string) => EXPORTED.test(key) && !key.startsWith('history/artifacts/');
export function concat(...parts: Uint8Array[]) {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let offset = 0; for (const p of parts) { out.set(p, offset); offset += p.length; } return out;
}
export const sha256 = async (data: Uint8Array) => hex(await crypto.subtle.digest('SHA-256', data as BufferSource));
export const blobSha256 = async (blob: Blob) => {
  const digest = new crypto.DigestStream('SHA-256');
  await blob.stream().pipeTo(digest);
  return hex(await digest.digest);
};
export const oid = async (type: string, bytes: Uint8Array) => {
  const digest = new crypto.DigestStream('SHA-1'), writer = digest.getWriter();
  await writer.write(enc.encode(`${type} ${bytes.length}\0`)); await writer.write(bytes); await writer.close();
  return hex(await digest.digest);
};
const pkt = (s: string) => (enc.encode(s).length + 4).toString(16).padStart(4, '0') + s;
export async function* gitPack(objects: { type: number; bytes: Uint8Array }[]) {
  const digest = new crypto.DigestStream('SHA-1'), writer = digest.getWriter();
  const header = new Uint8Array(12); header.set(enc.encode('PACK'));
  new DataView(header.buffer).setUint32(4, 2); new DataView(header.buffer).setUint32(8, objects.length);
  await writer.write(header); yield header;
  for (const { type, bytes } of objects) {
    let size = bytes.length, b = (type << 4) | (size & 15); size = Math.floor(size / 16);
    const objectHeader: number[] = [];
    while (size) { objectHeader.push(b | 128); b = size & 127; size = Math.floor(size / 128); }
    objectHeader.push(b);
    const header = new Uint8Array(objectHeader); await writer.write(header); yield header;
    const compressed: Uint8Array[] = [], compressor = new Deflate();
    compressor.onData = (chunk: Uint8Array) => compressed.push(chunk);
    for (let offset = 0; offset < bytes.length || offset === 0; offset += 65536) {
      compressor.push(bytes.subarray(offset, offset + 65536), offset + 65536 >= bytes.length);
      if (compressor.err) throw new Error(`Export compression failed: ${compressor.msg}`);
      while (compressed.length) { const chunk = compressed.shift()!; await writer.write(chunk); yield chunk; }
    }
  }
  await writer.close(); yield new Uint8Array(await digest.digest);
}
async function* chunksOf(value: any): AsyncGenerator<Uint8Array> {
  if (typeof value === 'string') { yield enc.encode(value); return; }
  if (value instanceof Blob) { yield* value.stream(); return; }
  if (value instanceof ArrayBuffer) { yield new Uint8Array(value); return; }
  if (ArrayBuffer.isView(value)) { yield new Uint8Array(value.buffer, value.byteOffset, value.byteLength); return; }
  yield* value;
}
export async function artifactObjectIndex(raw: R2Bucket, key: string, ref = 'main') {
  const stateKey = `state/artifact-objects/${await sha256(enc.encode(key))}/${ref}.json`;
  return { stateKey, value: await (await raw.get(stateKey))?.json<any>() };
}
export async function writeArtifactObject(env: Env, raw: R2Bucket, key: string, chunks: AsyncIterable<Uint8Array>, options: R2PutOptions = {}, ref = 'main', at?: Date) {
  const iterator = chunks[Symbol.asyncIterator](), parts: Uint8Array[] = []; let size = 0;
  for (;;) {
    const p = await iterator.next(); if (p.done) break;
    parts.push(p.value); size += p.value.length;
    if (size > LIMIT) {
      if (ref !== 'main') throw new Error(`Historical export exceeds Artifacts blob limit: ${key}`);
      const objectKey = `fallback/${key}/${new Date().toISOString()}-${crypto.randomUUID()}`;
      await putStream(raw, objectKey, (async function* () { yield* parts; for (;;) { const n = await iterator.next(); if (n.done) break; yield n.value; } })(), options);
      const { stateKey, value: previous } = await artifactObjectIndex(raw, key);
      const head = await raw.head(objectKey);
      await raw.put(stateKey, JSON.stringify({ backend: 'r2', reason: 'Artifacts 32 MB blob limit', key, objectKey, size: head?.size, options,
        history: [...(previous?.history ?? previous?.r2History ?? []), ...(previous?.objectKey ? [previous.objectKey] : [])],
        artifactHistory: previous?.backend === 'artifacts' ? { name: previous.name, commit: previous.commit, path: previous.path ?? 'content', epoch: previous.epoch, epochs: previous.epochs, previousCopies: previous.previousCopies } : previous?.artifactHistory,
        at: new Date().toISOString() }), { customMetadata: { backend: 'r2', reason: 'Artifacts 32 MB blob limit', size: String(head?.size ?? size) } });
      return;
    }
  }
  const bytes = concat(...parts); parts.length = 0;
  const checksum = await sha256(bytes);
  if (env.EXPORT_LAYOUT === 'trees-v2') {
    await writeExportTrees(env, [{ key, bytes, options, ref }]);
    return;
  }
  const { stateKey, value: previous } = await artifactObjectIndex(raw, key, ref);
  if (previous?.backend === 'artifacts' && previous.sha256 === checksum) return;
  const epoch = previous?.backend === 'artifacts' ? previous.epoch + (previous.bytesWritten + size > SHARD ? 1 : 0) : previous?.artifactHistory ? previous.artifactHistory.epoch + 1 : 0;
  const name = `obj-${await sha256(enc.encode(`${key}\0${ref}`))}-${epoch}`;
  const description = `GitHub export ${ref}: ${key}`.slice(0, 1024);
  let initial: string | undefined;
  try { initial = (await env.ARTIFACTS!.create(name, { description, setDefaultBranch: 'main' })).token; }
  catch (e) { if ((e as ArtifactsError).code !== 'ALREADY_EXISTS') throw e; }
  using repo = await env.ARTIFACTS!.get(name);
  const info = await repo.info();
  if (info.description !== description) throw new Error(`Artifacts export ownership mismatch: ${key}`);
  if (initial) await repo.revokeToken(initial);
  const token = await repo.createToken('write', 900);
  let commitHash: string;
  try {
    const dst = remote(info.remote.replace(/\/$/, ''), undefined, false, token.plaintext);
    const parent = (await dst.refs('git-receive-pack'))?.refs.find(([, r]) => r === 'refs/heads/main')?.[0];
    const blobHash = await oid('blob', bytes);
    const tree = concat(enc.encode('100644 content\0'), new Uint8Array(blobHash.match(/../g)!.map(b => parseInt(b, 16))));
    const treeHash = await oid('tree', tree), time = Math.floor((at?.getTime() ?? Date.now()) / 1000);
    const identity = `GitHub backup <backup@localhost> ${time} +0000`;
    const commit = enc.encode(`tree ${treeHash}\n${parent ? `parent ${parent}\n` : ''}author ${identity}\ncommitter ${identity}\n\n${key}\nsha256 ${checksum}\n`);
    commitHash = await oid('commit', commit);
    const command = pkt(`${parent ?? ZERO} ${commitHash} refs/heads/main\0report-status\n`) + '0000';
    const objects = gitPack([{ type: 3, bytes }, { type: 2, bytes: tree }, { type: 1, bytes: commit }]);
    const stream = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(enc.encode(command)); }, async pull(c) { const p = await objects.next(); if (p.done) c.close(); else c.enqueue(p.value); }, cancel() { void objects.return(undefined); } });
    const response = await dst.rpc('git-receive-pack', stream), report = await response.text();
    if (!response.ok || !/[0-9a-f]{4}unpack ok/.test(report) || /[0-9a-f]{4}ng /.test(report)) throw new Error(`Artifacts export push ${key}: ${response.status} ${report}`);
    const got = await repo.readFile({ ref: commitHash, path: 'content' });
    if (!got || got.size !== size || await blobSha256(got) !== checksum) throw new Error(`Artifacts export read-back mismatch: ${key}`);
  } finally { await repo.revokeToken(token.id); }
  const epochs = previous?.epochs ?? previous?.artifactHistory?.epochs ?? [];
  if (previous?.artifactHistory) epochs.push({ name: previous.artifactHistory.name, commit: previous.artifactHistory.commit, epoch: previous.artifactHistory.epoch });
  if (previous?.backend === 'artifacts' && previous.epoch !== epoch) epochs.push({ name: previous.name, commit: previous.commit, epoch: previous.epoch });
  await raw.put(stateKey, JSON.stringify({ backend: 'artifacts', key, name, remote: info.remote, commit: commitHash, epoch, epochs, sha256: checksum,
    bytesWritten: (previous?.epoch === epoch ? previous.bytesWritten ?? 0 : 0) + size, size, options,
    r2History: previous?.backend === 'r2' ? [...(previous.history ?? []), previous.objectKey] : previous?.r2History,
    at: new Date().toISOString() }),
    { customMetadata: { backend: 'artifacts', size: String(size) } });
}
/** R2-compatible collector facade. Auth/cache/state/coverage and old snapshots stay in raw R2. */
export function storageEnv(env: Env): Env {
  if (!env.ARTIFACTS || (env.BUCKET as any)._artifactStorage) return env;
  const raw = env.BUCKET;
  const read = async (key: string) => {
    const { value } = await artifactObjectIndex(raw, key);
    if (value?.backend === 'r2') return raw.get(value.objectKey ?? key);
    if (value?.backend !== 'artifacts') return null;
    using repo = await env.ARTIFACTS!.get(value.name);
    const blob = await repo.readFile({ ref: value.commit, path: value.path ?? 'content' });
    if (!blob) throw new Error(`Missing Artifacts export: ${key}`);
    return { ...value, key, customMetadata: value.options?.customMetadata, httpMetadata: value.options?.httpMetadata,
      uploaded: new Date(value.at), body: blob.stream(), bodyUsed: false, text: () => blob.text(), json: async () => JSON.parse(await blob.text()), arrayBuffer: () => blob.arrayBuffer(), blob: async () => blob };
  };
  const methods: Record<string, any> = {
    _artifactStorage: true,
    _putBackupStream: async (key: string, chunks: AsyncIterable<Uint8Array>, opts: R2PutOptions) => isExport(key) ? writeArtifactObject(env, raw, key, chunks, opts) : putStream(raw, key, chunks, opts),
    get: async (key: string, ...args: any[]) => isExport(key) ? await read(key) ?? raw.get(key, ...args) : raw.get(key, ...args),
    head: async (key: string) => {
      if (isExport(key)) {
        const { value } = await artifactObjectIndex(raw, key);
        if (value?.backend === 'artifacts') return { key, size: value.size, customMetadata: value.options?.customMetadata, httpMetadata: value.options?.httpMetadata };
        if (value?.backend === 'r2') return raw.head(value.objectKey ?? key);
      }
      return raw.head(key);
    },
    put: async (key: string, value: any, opts: R2PutOptions = {}) => isExport(key) ? writeArtifactObject(env, raw, key, chunksOf(value), opts) : raw.put(key, value, opts),
  };
  return { ...env, BUCKET: new Proxy(raw, { get(target, p) { if (p in methods) return methods[p as string]; const v = Reflect.get(target, p); return typeof v === 'function' ? v.bind(target) : v; } }) };
}
export async function migrateArtifacts(env: Env, after?: string) {
  if (env.EXPORT_LAYOUT === 'trees-v2') return migrateExportTrees(env, after);
  const prefixes = ['account/', 'app/', 'data/', 'history/', 'lfs/', 'orgs/', 'packages/'];
  const prefix = prefixes.find(p => after?.startsWith(p)) ?? prefixes[0];
  const raw = env.BUCKET, page = await raw.list({ prefix, startAfter: after, limit: 100, include: ['httpMetadata', 'customMetadata'] });
  const started = Date.now(); let last: string | undefined;
  const importOne = async (object: R2Object) => {
    if (!EXPORTED.test(object.key) || object.key.startsWith('history/artifacts/')) return;
    const doneKey = `state/artifacts-export-migrated/${await sha256(enc.encode(object.key))}.json`;
    if (await raw.head(doneKey)) return;
    const legacy = object.key.match(/^history\/(.+)\/[a-f0-9]{64}\.json$/), key = legacy?.[1] ?? object.key, ref = legacy ? 'r2-history' : 'main';
    const { value } = await artifactObjectIndex(raw, key, ref);
    if (!legacy && value?.backend === 'artifacts') return;
    if (legacy && object.size > LIMIT) {
      await raw.put(doneKey, JSON.stringify({ key: object.key, backend: 'r2', reason: 'Artifacts 32 MB blob limit', size: object.size }),
        { customMetadata: { backend: 'r2', reason: 'Artifacts 32 MB blob limit', size: String(object.size) } });
      return;
    }
    const body = await raw.get(object.key); if (!body) return;
    await writeArtifactObject(env, raw, key, body.body, { httpMetadata: object.httpMetadata, customMetadata: object.customMetadata }, ref, object.uploaded);
    await raw.put(doneKey, JSON.stringify({ key: object.key, at: new Date().toISOString() }));
  };
  for (let offset = 0; offset < page.objects.length;) {
    // Four independent small files, at most 8 MB input combined. A large file runs alone.
    const batch: R2Object[] = []; let bytes = 0;
    while (offset < page.objects.length && batch.length < 4) {
      const object = page.objects[offset];
      if (batch.length && bytes + object.size > 8_000_000) break;
      batch.push(object); bytes += object.size; offset++;
      if (bytes > 8_000_000) break;
    }
    // Different legacy versions share one Git branch and must update its parent sequentially.
    const tails = new Map<string, Promise<void>>();
    const results = await Promise.allSettled(batch.map(object => {
      const key = object.key.match(/^history\/(.+)\/[a-f0-9]{64}\.json$/)?.[1] ?? object.key;
      const pending = (tails.get(key) ?? Promise.resolve()).then(() => importOne(object));
      tails.set(key, pending); return pending;
    }));
    const failure = results.find(r => r.status === 'rejected');
    if (failure?.status === 'rejected') throw failure.reason;
    last = batch.at(-1)!.key;
    await raw.put('state/artifacts-export-migration.json', JSON.stringify({ prefix, last, next: last, at: new Date().toISOString(), complete: false }));
    if (Date.now() - started > 5 * 60e3) break;
  }
  const pageComplete = !page.truncated && last === page.objects.at(-1)?.key;
  const nextPrefix = prefixes[prefixes.indexOf(prefix) + 1];
  const complete = pageComplete && !nextPrefix;
  const next = pageComplete ? nextPrefix : last;
  await raw.put('state/artifacts-export-migration.json', JSON.stringify({ prefix, last, next, at: new Date().toISOString(), complete }));
  if (!complete) await env.QUEUE.send({ migrateArtifacts: true, after: next });
}
