// Native Git file trees: one export repository per source scope, rotated before platform limits.
// Old per-file repositories remain readable through their indexes and are never deleted here.
import type { Env } from './index.ts';
import { remote, fetchPack } from './git.ts';
import { verifyBlobPack } from './verify-blob.ts';
import { artifactObjectIndex, blobSha256, concat, gitPack, oid, sha256, storageEnv } from './artifact-store.ts';

const enc = new TextEncoder(), ZERO = '0'.repeat(40), LAYOUT = 'trees-v2';
const LIMIT = 32_000_000, SHARD = 650_000_000;
const prefixes = ['account/', 'app/', 'data/', 'history/', 'lfs/', 'orgs/', 'packages/'];
export interface ExportFile { key: string; bytes: Uint8Array; options?: R2PutOptions; ref?: string; sourceKey?: string }
type Entry = { mode: string; hash: string; child?: Tree };
type Tree = Map<string, Entry>;
const hashKey = (key: string) => sha256(enc.encode(key));
const pkt = (s: string) => (enc.encode(s).length + 4).toString(16).padStart(4, '0') + s;
const legacy = (key: string) => key.match(/^history\/(.+)\/([a-f0-9]{64})\.json$/);

export function exportLocation(key: string) {
  const parts = key.split('/');
  if (parts.some(p => !p || p === '.' || p === '..' || p.includes('\0'))) throw new Error(`Invalid export path: ${key}`);
  if (parts[0] === 'data') return { scope: parts.slice(0, 3).join('/'), path: parts.slice(3).join('/') };
  if (parts[0] === 'orgs') return { scope: parts.slice(0, 2).join('/'), path: parts.slice(2).join('/') };
  if (parts[0] === 'lfs') return { scope: `lfs/${parts[1].slice(0, 2)}`, path: parts.slice(1).join('/') };
  if (parts[0] === 'packages') return { scope: parts.slice(0, 2).join('/'), path: parts.slice(2).join('/') };
  return { scope: parts[0], path: parts.slice(1).join('/') };
}

async function marker(env: Env, sourceKey: string, record: any) {
  const key = `state/artifacts-export-migrated/${await hashKey(sourceKey)}.json`;
  await env.BUCKET.put(key, JSON.stringify({ sourceKey, ...record, layout: LAYOUT }), {
    customMetadata: { layout: LAYOUT, backend: record.backend, sha256: record.sha256 ?? '', commit: record.commit ?? '', reason: record.reason ?? '' },
  });
}

async function locked<T>(env: Env, scope: string, fn: () => Promise<T>) {
  const lock = env.LOCKS.get(env.LOCKS.idFromName(`export-tree:${scope}`)), holder = crypto.randomUUID();
  const lease = (ms: number) => lock.fetch(new Request('https://lock/', { method: 'POST', body: JSON.stringify({ holder, ms }) }));
  const until = Date.now() + 60_000;
  while (!(await lease(180_000)).ok) {
    if (Date.now() >= until) throw new Error(`Export tree busy: ${scope}`);
    await new Promise(resolve => setTimeout(resolve, 100 + Math.random() * 150));
  }
  try { return await fn(); } finally { await lease(0); }
}

/** Files in one scope become ONE ordinary Git commit, preserving all unrelated tree entries. */
export async function writeExportTrees(env: Env, files: ExportFile[]) {
  const groups = new Map<string, ExportFile[]>();
  for (const file of files) {
    const scope = exportLocation(file.key).scope;
    const group = groups.get(scope) ?? []; group.push(file); groups.set(scope, group);
  }
  for (const [scope, inputs] of groups) await locked(env, scope, async () => {
    const prepared: { file: ExportFile; path: string; checksum: string; previous: any; stateKey: string }[] = [];
    for (const file of inputs) {
      if (file.bytes.length > LIMIT) throw new Error('Oversized file must use the R2 fallback');
      const checksum = await sha256(file.bytes), ref = file.ref ?? 'main';
      const { stateKey, value: previous } = await artifactObjectIndex(env.BUCKET, file.key, ref);
      // A live grouped write that won the lock is newer than the old R2 migration payload.
      if (previous?.layout === LAYOUT && (file.sourceKey && ref === 'main' || previous.sha256 === checksum)) {
        if (file.sourceKey) await marker(env, file.sourceKey, previous);
        continue;
      }
      const original = exportLocation(file.key).path;
      const path = ref === 'r2-history' ? `.versions/${original}/${checksum}.json` : original;
      if (!path) throw new Error(`Empty export path: ${file.key}`);
      prepared.push({ file, path, checksum, previous, stateKey });
    }
    if (!prepared.length) return;
    const stateKey = `state/artifact-trees/${await hashKey(scope)}.json`;
    const state = await (await env.BUCKET.get(stateKey))?.json<any>();
    const added = prepared.reduce((n, p) => n + p.file.bytes.length, 0);
    const epoch = (state?.epoch ?? 0) + (state && state.bytesWritten + added > SHARD ? 1 : 0);
    const name = `exports-${scope.replace(/[^a-zA-Z0-9._-]/g, '-').slice(0, 48)}-${(await hashKey(scope)).slice(0, 16)}-${epoch}`;
    const description = `GitHub backup exports: ${scope}`;
    let initial: string | undefined;
    // A state entry proves this repo was already created; avoid create/ALREADY_EXISTS on every write.
    if (state?.name !== name) {
      try { initial = (await env.ARTIFACTS!.create(name, { description, setDefaultBranch: 'main' })).token; }
      catch (e) { if ((e as ArtifactsError).code !== 'ALREADY_EXISTS') throw e; }
    }
    using repo = await env.ARTIFACTS!.get(name);
    const info = await repo.info();
    if (info.description !== description) throw new Error(`Export tree ownership mismatch: ${name}`);
    if (initial) await repo.revokeToken(initial);
    const token = await repo.createToken('write', 900);
    let commitHash: string;
    try {
      const dst = remote(info.remote.replace(/\/$/, ''), undefined, false, token.plaintext);
      const parent = (await dst.refs('git-receive-pack'))?.refs.find(([, r]) => r === 'refs/heads/main')?.[0];
      const readTree = async (hash?: string): Promise<Tree> => {
        if (!hash) return new Map();
        const entries = await repo.readTree(hash);
        if (!entries) throw new Error(`Missing export Git tree: ${hash}`);
        return new Map(entries.map(e => [e.name, { mode: e.mode, hash: e.hash }]));
      };
      const commit = parent ? await repo.readCommit(parent) : undefined;
      if (parent && !commit) throw new Error('Missing export parent commit');
      const root = await readTree(commit?.treeHash);
      const objects: { type: number; bytes: Uint8Array }[] = [];
      const blobs = new Set<string>();
      for (const p of prepared) {
        const blob = await oid('blob', p.file.bytes);
        if (!blobs.has(blob)) { objects.push({ type: 3, bytes: p.file.bytes }); blobs.add(blob); }
        const parts = p.path.split('/'); let tree = root;
        for (const part of parts.slice(0, -1)) {
          let entry = tree.get(part);
          if (entry && !/^0?40000$/.test(entry.mode)) throw new Error(`Export path conflicts with a file: ${p.path}`);
          if (!entry) { entry = { mode: '40000', hash: '', child: new Map() }; tree.set(part, entry); }
          entry.child ??= await readTree(entry.hash || undefined); tree = entry.child;
        }
        tree.set(parts.at(-1)!, { mode: '100644', hash: blob });
      }
      const encodeTree = async (tree: Tree): Promise<string> => {
        for (const entry of tree.values()) if (entry.child) entry.hash = await encodeTree(entry.child);
        const entries = [...tree].sort(([an, a], [bn, b]) => {
          const aa = enc.encode(an + (/^0?40000$/.test(a.mode) ? '/' : '')), bb = enc.encode(bn + (/^0?40000$/.test(b.mode) ? '/' : ''));
          for (let n = 0; n < Math.min(aa.length, bb.length); n++) if (aa[n] !== bb[n]) return aa[n] - bb[n];
          return aa.length - bb.length;
        });
        const bytes = concat(...entries.map(([name, e]) => concat(enc.encode(`${e.mode.replace(/^0/, '')} ${name}\0`), new Uint8Array(e.hash.match(/../g)!.map(b => parseInt(b, 16))))));
        objects.push({ type: 2, bytes }); return oid('tree', bytes);
      };
      const treeHash = await encodeTree(root), time = Math.floor(Date.now() / 1000);
      const identity = `GitHub backup <backup@localhost> ${time} +0000`;
      const bytes = enc.encode(`tree ${treeHash}\n${parent ? `parent ${parent}\n` : ''}author ${identity}\ncommitter ${identity}\n\nBackup ${scope}: ${prepared.length} export files\n`);
      commitHash = await oid('commit', bytes); objects.push({ type: 1, bytes });
      const command = pkt(`${parent ?? ZERO} ${commitHash} refs/heads/main\0report-status\n`) + '0000';
      const pack = gitPack(objects);
      const stream = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(enc.encode(command)); }, async pull(c) { const p = await pack.next(); if (p.done) c.close(); else c.enqueue(p.value); }, cancel() { void pack.return(undefined); } });
      const response = await dst.rpc('git-receive-pack', stream), report = await response.text();
      if (!response.ok || !/[0-9a-f]{4}unpack ok/.test(report) || /[0-9a-f]{4}(ng |ERR )/.test(report)) throw new Error(`Export tree push ${scope}: ${response.status} ${report}`);
      for (let n = 0; n < prepared.length; n += 4) {
        const results = await Promise.allSettled(prepared.slice(n, n + 4).map(async p => {
          await verifyExportFile(repo, commitHash, p.path, p.file.bytes, p.checksum, async hash => verifyBlobPack(await fetchPack(dst, [hash], [], undefined, true), p.file.bytes.length, p.checksum, hash));
        }));
        const failure = results.find(r => r.status === 'rejected');
        if (failure?.status === 'rejected') throw failure.reason;
      }
    } finally { await repo.revokeToken(token.plaintext); }
    const archives = state?.archives ?? [];
    if (state && state.epoch !== epoch) archives.push({ name: state.name, commit: state.commit, epoch: state.epoch });
    await env.BUCKET.put(stateKey, JSON.stringify({ layout: LAYOUT, scope, name, epoch, commit: commitHash, archives,
      bytesWritten: (state?.epoch === epoch ? state.bytesWritten : 0) + added, at: new Date().toISOString() }), { customMetadata: { layout: LAYOUT, name, scope } });
    const persist = async (p: typeof prepared[number]) => {
      const old = p.previous;
      const previousCopies = [...(old?.previousCopies ?? []), ...(old?.artifactHistory ? [old.artifactHistory] : []), ...(old?.backend === 'artifacts' && old.layout !== LAYOUT ? [{ name: old.name, commit: old.commit, path: old.path ?? 'content', epochs: old.epochs }] : [])];
      const record = { backend: 'artifacts', layout: LAYOUT, key: p.file.key, scope, name, remote: info.remote, path: p.path, commit: commitHash,
        sha256: p.checksum, size: p.file.bytes.length, options: p.file.options ?? {}, epoch, previousCopies,
        r2History: old?.backend === 'r2' ? [...(old.history ?? []), old.objectKey] : old?.r2History, at: new Date().toISOString() };
      await env.BUCKET.put(p.stateKey, JSON.stringify(record), { customMetadata: { backend: 'artifacts', layout: LAYOUT, size: String(record.size) } });
      if (p.file.sourceKey) await marker(env, p.file.sourceKey, record);
    };
    for (let n = 0; n < prepared.length; n += 8) {
      const tails = new Map<string, Promise<void>>();
      const results = await Promise.allSettled(prepared.slice(n, n + 8).map(p => {
        const pending = (tails.get(p.stateKey) ?? Promise.resolve()).then(() => persist(p));
        tails.set(p.stateKey, pending); return pending;
      }));
      const failure = results.find(r => r.status === 'rejected');
      if (failure?.status === 'rejected') throw failure.reason;
    }
  });
}

/** Continue the same private migration job. Cut over its cursor once, under the existing job lease. */
export async function migrateExportTrees(env: Env, after?: string) {
  const raw = env.BUCKET, stateKey = 'state/artifacts-export-migration.json';
  const state = await (await raw.get(stateKey))?.json<any>();
  if (state?.layout === LAYOUT && state.complete) return;
  // Incoming retry messages can carry a v1 cursor. The durable v2 cursor is authoritative.
  after = state?.layout === LAYOUT ? state.next : undefined;
  const prefix = prefixes.find(p => after?.startsWith(p)) ?? prefixes[0];
  const page = await raw.list({ prefix, startAfter: after, limit: 100, include: ['customMetadata', 'httpMetadata'] });
  const started = Date.now(); let last: string | undefined;
  let batch: ExportFile[] = [], bytes = 0;
  const flush = async () => { if (batch.length) { await writeExportTrees(env, batch); batch = []; bytes = 0; } };
  const progress = async (complete: boolean, next?: string) => {
    const value = { layout: LAYOUT, prefix, last, next, complete, at: new Date().toISOString() };
    await raw.put(stateKey, JSON.stringify(value), { customMetadata: { layout: LAYOUT, prefix, complete: String(complete), at: value.at } });
  };
  await progress(false, after);
  for (const object of page.objects) {
    if (object.key.startsWith('history/artifacts/')) { last = object.key; continue; }
    const doneKey = `state/artifacts-export-migrated/${await hashKey(object.key)}.json`;
    if ((await raw.head(doneKey))?.customMetadata?.layout === LAYOUT) { last = object.key; continue; }
    const old = legacy(object.key), key = old?.[1] ?? object.key, ref = old ? 'r2-history' : 'main';
    const current = (await artifactObjectIndex(raw, key)).value;
    if (!old && current?.backend === 'r2' && current.size > LIMIT) {
      const index = await artifactObjectIndex(raw, key);
      await raw.put(index.stateKey, JSON.stringify({ ...current, layout: LAYOUT }), { customMetadata: { backend: 'r2', layout: LAYOUT, size: String(current.size), reason: current.reason } });
      await marker(env, object.key, current); last = object.key; continue;
    }
    // A legacy payload identical to a checksum-verified native Git file is already preserved there.
    if (old && current?.layout === LAYOUT && current.sha256 === old[2]) {
      await marker(env, object.key, current); last = object.key; continue;
    }
    if (!old && current?.layout === LAYOUT) { await marker(env, object.key, current); last = object.key; continue; }
    if (object.size > LIMIT) {
      await flush();
      const record = { backend: 'r2', reason: 'Artifacts 32 MB blob limit', key, objectKey: object.key, size: object.size,
        options: { customMetadata: object.customMetadata, httpMetadata: object.httpMetadata }, at: new Date().toISOString() };
      if (!old) {
        const index = await artifactObjectIndex(raw, key);
        await raw.put(index.stateKey, JSON.stringify(record), { customMetadata: { backend: 'r2', size: String(object.size), reason: record.reason, layout: LAYOUT } });
      }
      await marker(env, object.key, record); last = object.key; continue;
    }
    // Preserve the freshest already-collected export rather than replacing it with an older R2 copy.
    const identicalR2 = current?.sha256 && current.sha256 === object.customMetadata?.sha256;
    const body = !old && current?.backend === 'artifacts' && !identicalR2 ? await storageEnv(env).BUCKET.get(key) : await raw.get(object.key);
    if (!body) throw new Error(`Missing migration source: ${object.key}`);
    if (batch.length && bytes + body.size > 8_000_000) await flush();
    const data = new Uint8Array(await body.arrayBuffer());
    if (old && await sha256(data) !== old[2]) throw new Error(`Legacy export hash mismatch: ${object.key}`);
    batch.push({ key, bytes: data, ref, sourceKey: object.key, options: !old && current?.options ? current.options : { customMetadata: object.customMetadata, httpMetadata: object.httpMetadata } });
    bytes += data.length; last = object.key;
    if (bytes >= 8_000_000 || batch.length >= 100 || Date.now() - started > 5 * 60e3) {
      await flush(); await progress(false, last);
      if (Date.now() - started > 5 * 60e3) break;
    }
  }
  await flush();
  const pageComplete = !page.truncated && last === page.objects.at(-1)?.key;
  const nextPrefix = prefixes[prefixes.indexOf(prefix) + 1];
  const complete = pageComplete && !nextPrefix;
  const next = pageComplete ? nextPrefix : last;
  await progress(complete, next);
  if (!complete) await env.QUEUE.send({ migrateArtifacts: true, after: next });
}

/** A path lookup can fail inside Artifacts even after a successful Git push.
 * Reading the immutable blob avoids that resolver while retaining byte verification.
 * The commit/tree path was constructed from this exact blob ID before the push.
 */
export async function verifyExportFile(repo: Pick<ArtifactsRepo, 'readFile' | 'readBlob'>, commit: string, path: string, bytes: Uint8Array, checksum: string, gitFallback?: (hash: string) => Promise<void>) {
  // Avoid repeated buffering failures on large objects; native Git streams the same verified bytes.
  if (bytes.length >= 16_000_000 && gitFallback) { await gitFallback(await oid('blob', bytes)); return; }
  let file: Blob | null;
  try { file = await repo.readFile({ ref: commit, path }); }
  catch (error) {
    if ((error as ArtifactsError).code !== 'INTERNAL_ERROR') throw error;
    try { file = await repo.readBlob(await oid('blob', bytes)); }
    catch (blobError) {
      if ((blobError as ArtifactsError).code === 'INTERNAL_ERROR' && gitFallback) { await gitFallback(await oid('blob', bytes)); return; }
      throw new Error(`Export read-back ${path} (${bytes.length} bytes): path=${String(error)}; blob=${String(blobError)}`);
    }
  }
  if (!file || file.size !== bytes.length || await blobSha256(file) !== checksum) throw new Error(`Export tree read-back mismatch: ${path}`);
}
