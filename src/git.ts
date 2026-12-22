// Git over smart HTTP (protocol v0): read refs, fetch packs, push them. Used for GitHub (source),
// R2 (bundle snapshots) and the forge (mirror pushes). No git binary; packs pass through unparsed.

import { forge } from './forge.ts';
import type { Env } from './index.ts';

export type Ref = [sha: string, name: string];
export type Remote = ReturnType<typeof remote>;
export type Advertisement = { refs: Ref[]; head?: string };

const enc = new TextEncoder();
const dec = new TextDecoder();
const ZERO = '0'.repeat(40);

/**
 * Back up one git repository: an R2 bundle when its refs changed, then (if the forge is configured)
 * a push of the changed refs to the forge mirror. Returns null when the repository doesn't exist (or, if
 * optional, isn't readable: wikis that were never created, gists that were deleted).
 */
export async function backupGit(
  env: Env,
  key: string,
  url: string,
  auth: string | undefined,
  mirror?: { name: string; source: string },
  optional = false,
) {
  const src = remote(url, auth, optional);
  const adv = await src.refs('git-upload-pack');
  if (!adv) return null;
  const refsText = adv.refs.map(([sha, name]) => `${sha} ${name}\n`).join('');
  const hash = hex(await crypto.subtle.digest('SHA-256', enc.encode(refsText)));
  const stateKey = `state/${key}.json`;
  const state = await (await env.BUCKET.get(stateKey))?.json<{ hash: string }>();
  const changed = state?.hash !== hash;
  // R2 bundle: the store without Artifacts, and the fallback when an Artifacts push fails, so a change is never
  // in neither. Snapshots are never overwritten: force-pushes and deletions at the source can't destroy them.
  // An empty repository (never pushed, or every ref deleted) has nothing to bundle: an empty marker records it.
  const saveBundle = async () => {
    if (!changed) return;
    const snapshot = `repos/${key}/${new Date().toISOString()}.${adv.refs.length ? 'bundle' : 'empty'}`;
    if (adv.refs.length) {
      const pack = await fetchPack(src, adv.refs.map(([sha]) => sha));
      await putStream(env.BUCKET, snapshot, prepend(`# v2 git bundle\n${refsText}\n`, pack), { customMetadata: { refsHash: hash } });
    } else {
      await env.BUCKET.put(snapshot, '');
    }
    await env.BUCKET.put(stateKey, JSON.stringify({ hash, key: snapshot, at: new Date().toISOString(), refs: adv.refs.length }));
    console.log(`${key}: saved ${snapshot}`);
  };
  if (env.FORGE_TOKEN && mirror) await pushMirror(env, src, adv, mirror);
  let artifacts;
  if (!env.ARTIFACTS) await saveBundle();
  else {
    const retainUnsupported = async (exception: any) => {
      await saveBundle();
      const current = await (await env.BUCKET.get(stateKey))?.json<any>();
      const snapshot = exception.snapshot ?? current?.key;
      const fallback = snapshot && await env.BUCKET.head(snapshot);
      if (!fallback || fallback.customMetadata?.refsHash !== hash) throw new Error(`Unsupported Artifacts source has no matching R2 snapshot: ${key}`);
      const result = { verified: false, unsupported: true, reason: exception.reason, snapshot, snapshotBytes: fallback.size, refsHash: hash, blobBytes: exception.blobBytes, code: exception.code };
      await env.BUCKET.put(`coverage/artifacts/${key}.json`, JSON.stringify({ at: new Date().toISOString(), ...result }));
      return result;
    };
    // Explicitly diagnosed platform exceptions apply only to the exact observed ref set.
    // A new upstream ref set is attempted again, so this cannot conceal a later storage failure.
    const unsupported = await (await env.BUCKET.get(`state/artifacts-unsupported/${key}.json`))?.json<any>();
    if (unsupported?.source === url && unsupported.refsHash === hash && (unsupported.blobBytes > 32_000_000 || unsupported.code === 'artifacts_git_receive_pack_object_too_large')) {
      artifacts = await retainUnsupported(unsupported);
      return { hash, refs: adv.refs, changed, artifacts };
    }
    try {
      artifacts = await pushArtifacts(env, key, url, src, adv, hash);
    } catch (e) {
      if (String(e).includes('ERR artifacts_git_receive_pack_object_too_large')) {
        const exception = { source: url, refsHash: hash, code: 'artifacts_git_receive_pack_object_too_large', reason: 'Artifacts rejected an original Git object above its platform size limit; unmodified Git history retained in private R2.' };
        artifacts = await retainUnsupported(exception);
        await env.BUCKET.put(`state/artifacts-unsupported/${key}.json`, JSON.stringify({ ...exception, snapshot: artifacts.snapshot, at: new Date().toISOString() }));
        return { hash, refs: adv.refs, changed, artifacts };
      }
      await env.BUCKET.put(`coverage/artifacts/${key}.json`, JSON.stringify({ at: new Date().toISOString(), verified: false, error: String(e) }));
      await saveBundle();
      throw e;
    }
    await env.BUCKET.put(stateKey, JSON.stringify({ hash, artifacts, at: new Date().toISOString(), refs: adv.refs.length }));
  }
  return { hash, refs: adv.refs, changed, artifacts };
}

const ARCHIVE = 'refs/tags/__gh_backup/';

/** Direct Artifacts storage, independent of the abandoned forge. Old tips remain reachable forever. */
export async function pushArtifacts(env: Env, key: string, source: string, src: Remote, adv: Advertisement, hash: string) {
  const name = `gh-${key.replace(/[^a-zA-Z0-9._-]/g, '-').slice(0, 60)}-${hex(await crypto.subtle.digest('SHA-256', enc.encode(source))).slice(0, 32)}`;
  const description = `GitHub backup: ${source}`;
  let initialToken: string | undefined;
  try {
    initialToken = (await env.ARTIFACTS!.create(name, { description, setDefaultBranch: adv.head ?? 'main' })).token;
  } catch (e) {
    if ((e as ArtifactsError).code !== 'ALREADY_EXISTS') throw e;
  }
  using repo = await env.ARTIFACTS!.get(name);
  const info = await repo.info();
  if (info.description !== description) throw new Error(`Artifacts ${name}: source ownership mismatch`);
  if (initialToken) await repo.revokeToken(initialToken);
  const token = await repo.createToken('write', 900);
  try {
    const dst = remote(info.remote.replace(/\/$/, ''), undefined, false, token.plaintext);
    const have = new Map((await dst.refs('git-receive-pack'))?.refs.filter(([, r]) => r !== 'HEAD').map(([sha, r]) => [r, sha]));
    const original = adv.refs.filter(([, ref]) => ref !== 'HEAD');
    if (original.some(([, ref]) => ref.startsWith(ARCHIVE))) throw new Error('Source uses the reserved Artifacts backup tag prefix');
    const archive = (refs: Ref[]): Ref[] => [...new Set(refs.map(([sha]) => sha))].map(sha => [sha, ARCHIVE + sha]);
    const push = async (refs: Ref[], pack?: AsyncIterable<Uint8Array>) => {
      if (!refs.length) return;
      const commands = refs.map(([sha, ref], i) => pkt(`${have.get(ref) ?? ZERO} ${sha} ${ref}${i ? '' : '\0report-status'}\n`)).join('') + '0000';
      const response = await dst.rpc('git-receive-pack', pack ? toStream(prepend(commands, pack)) : commands);
      const report = await response.text();
      if (!response.ok || !/[0-9a-f]{4}unpack ok/.test(report) || /[0-9a-f]{4}ng /.test(report)) throw new Error(`Artifacts ${name} push failed: ${response.status} ${report}`);
      for (const [sha, ref] of refs) have.set(ref, sha);
    };
    const wanted = [...original, ...archive(original)];
    const updates = wanted.filter(([sha, ref]) => have.get(ref) !== sha);
    if (updates.length) await push(updates, await fetchPack(src, updates.map(([sha]) => sha), [...new Set(have.values())]));

    // Import older R2 snapshots too: a branch force-pushed before this migration must not lose history.
    const stateKey = `state/artifacts/${key}.json`;
    const previous = await (await env.BUCKET.get(stateKey))?.json<any>();
    const migrated = new Set<string>(previous?.id === info.id ? previous.migrated ?? [] : []);
    if (!previous?.seeded || previous.id !== info.id) {
      let cursor: string | undefined;
      do {
        const page = await env.BUCKET.list({ prefix: `repos/${key}/`, cursor });
        for (const object of page.objects) {
          if (migrated.has(object.key) || !object.key.endsWith('.bundle')) continue;
          const body = await env.BUCKET.get(object.key);
          if (!body) throw new Error(`Missing migration snapshot ${object.key}`);
          const reader = body.body.getReader();
          let header = new Uint8Array(), end = -1;
          while (end < 0) {
            const part = await reader.read();
            if (part.done) throw new Error(`Invalid Git bundle ${object.key}`);
            const combined = new Uint8Array(header.length + part.value.length);
            combined.set(header); combined.set(part.value, header.length); header = combined;
            for (let n = 0; n + 1 < header.length; n++) if (header[n] === 10 && header[n + 1] === 10) { end = n + 2; break; }
            if (end < 0 && header.length > 4 << 20) throw new Error('Git bundle header exceeds migration limit');
          }
          const text = dec.decode(header.subarray(0, end));
          if (!text.startsWith('# v2 git bundle\n')) throw new Error(`Unsupported Git bundle ${object.key}`);
          const refs = [...text.matchAll(/^([0-9a-f]{40}) (.+)$/gm)].map(m => [m[1], m[2]] as Ref);
          const old = archive(refs).filter(([sha, ref]) => have.get(ref) !== sha);
          try {
            if (old.length) await push(old, (async function* () {
              yield header.subarray(end);
              for (;;) { const part = await reader.read(); if (part.done) break; yield part.value; }
            })());
          } finally { await reader.cancel(); }
          migrated.add(object.key);
          await env.BUCKET.put(`history/artifacts/${key}/${object.key.split('/').pop()}.json`, JSON.stringify({ snapshot: object.key, refs }));
          await env.BUCKET.put(stateKey, JSON.stringify({ id: info.id, migrated: [...migrated] }));
        }
        cursor = page.truncated ? page.cursor : undefined;
      } while (cursor);
    }
    const verified = new Map((await dst.refs('git-upload-pack'))?.refs.map(([sha, ref]) => [ref, sha]));
    for (const [sha, ref] of wanted) if (verified.get(ref) !== sha) throw new Error(`Artifacts ${name}: ref verification failed for ${ref}`);
    for (const [ref, sha] of have) if (ref.startsWith(ARCHIVE) && verified.get(ref) !== sha) throw new Error(`Artifacts ${name}: historical ref verification failed for ${ref}`);
    const record = { id: info.id, name, remote: info.remote, source, hash, refs: adv.refs, defaultBranch: adv.head,
      seeded: true, migrated: [...migrated], at: new Date().toISOString() };
    await env.BUCKET.put(stateKey, JSON.stringify(record));
    await env.BUCKET.put(`coverage/artifacts/${key}.json`, JSON.stringify({ at: record.at, name, remote: info.remote, hash, refs: original.length, verified: true, historicalSnapshots: migrated.size }));
    return { name, remote: info.remote, verified: true, historicalSnapshots: migrated.size };
  } finally { await repo.revokeToken(token.id); }
}

// Pushes only refs that differ, with a pack of only the objects the mirror lacks; removes refs the source
// deleted. The forge refuses to delete its default branch, so it follows the source's default branch first.
async function pushMirror(env: Env, src: Remote, adv: Advertisement, mirror: { name: string; source: string }) {
  const f = forge(env);
  const repo = await f.ensure(mirror.name, mirror.source, adv.head);
  const dst = f.git(mirror.name);
  const have = new Map((await dst.refs('git-receive-pack'))?.refs.map(([sha, ref]) => [ref, sha]));
  const updates = adv.refs.filter(([sha, ref]) => ref !== 'HEAD' && have.get(ref) !== sha);
  const sourceRefs = new Set(adv.refs.map(([, ref]) => ref));
  const deletions: Ref[] = [...have.keys()].filter((ref) => ref !== 'HEAD' && !sourceRefs.has(ref)).map((ref) => [ZERO, ref]);

  const push = async (refs: Ref[], pack?: AsyncGenerator<Uint8Array>) => {
    const commands = refs.map(([sha, ref], i) => pkt(`${have.get(ref) ?? ZERO} ${sha} ${ref}${i ? '' : '\0report-status'}\n`)).join('') + '0000';
    const res = await dst.rpc('git-receive-pack', pack ? toStream(prepend(commands, pack)) : commands);
    const report = dec.decode(await res.arrayBuffer());
    // Refs are updated one by one; the only refusal tolerated is deleting the storage's HEAD (see below).
    const refused = [...report.matchAll(/[0-9a-f]{4}ng (\S+) (.*)/g)];
    if (!res.ok || !/[0-9a-f]{4}unpack ok/.test(report) || refused.some(([, , why]) => !why.includes('deletion of the current branch'))) throw new Error(`${mirror.name} mirror push: ${res.status} ${report}`);
    for (const [, ref] of refused) console.warn(`${mirror.name}: kept ${ref}, deleted at the source: it is the branch the mirror was created with, which the forge's storage can't delete`);
  };
  if (updates.length) await push(updates, await fetchPack(src, updates.map(([sha]) => sha), [...new Set(have.values())]));
  let defaultBranch = repo.default_branch;
  if (adv.head && defaultBranch !== adv.head && sourceRefs.has(`refs/heads/${adv.head}`)) {
    await f.patch(mirror.name, { defaultBranch: adv.head });
    defaultBranch = adv.head;
  }
  // Only a source with no branches left has no default to move to: the mirror keeps its last one. (The
  // forge's storage also never deletes the branch a mirror was created with; push() tolerates that.)
  const removable = deletions.filter(([, ref]) => ref !== `refs/heads/${defaultBranch}`);
  if (removable.length) await push(removable);
  if (updates.length || removable.length) console.log(`${mirror.name}: mirrored ${updates.length} ref(s), removed ${removable.length} obsolete ref(s)`);
}

// optional: 401/403 also mean "not there" (GitHub answers those for wikis and gists a token can't see).
export function remote(url: string, basicAuth?: string, optional = false, bearerAuth?: string) {
  const headers: Record<string, string> = { 'user-agent': 'git/2.43.0 (gh-backup)' };
  if (basicAuth) headers.authorization = 'Basic ' + btoa(basicAuth);
  if (bearerAuth) headers.authorization = `Bearer ${bearerAuth}`;
  return {
    async refs(service: string): Promise<Advertisement | null> {
      const res = await fetch(`${url}/info/refs?service=${service}`, { headers });
      if (res.status === 404 || (optional && (res.status === 401 || res.status === 403))) return null;
      if (!res.ok) throw new Error(`${url} info/refs: ${res.status}`);
      const buf = new Uint8Array(await res.arrayBuffer());
      return { refs: parseRefs(buf), head: dec.decode(buf).match(/symref=HEAD:refs\/heads\/([^\s\0]+)/)?.[1] };
    },
    rpc: (service: string, body: BodyInit) =>
      fetch(`${url}/${service}`, {
        method: 'POST',
        headers: { ...headers, 'content-type': `application/x-${service}-request`, accept: `application/x-${service}-result` },
        body,
      }),
  };
}

// Self-contained pack with everything reachable from `wants` minus what's reachable from `haves`.
// filter: partial-clone filter (`blob:limit=1024`), if the server supports it.
export async function fetchPack(src: Remote, wants: string[], haves: string[] = [], filter?: string, trailingFlush = false) {
  const body = [...new Set(wants)].map((sha, i) => pkt(`want ${sha}${i ? '' : ` ofs-delta${filter ? ' filter' : ''}`}\n`)).join('') +
    (filter ? pkt(`filter ${filter}\n`) : '') + '0000' +
    haves.map((sha) => pkt(`have ${sha}\n`)).join('') + pkt('done\n');
  const res = await src.rpc('git-upload-pack', body);
  if (!res.ok || !res.body) throw new Error(`upload-pack: ${res.status}`);
  return verifiedPack(res.body, trailingFlush);
}

// Advertisement -> [sha, ref] for HEAD, branches, tags and pull request heads (skips peeled ^{} lines,
// refs/pull/N/merge and anything else).
export function parseRefs(buf: Uint8Array): Ref[] {
  const out: Ref[] = [];
  for (let i = 0; i + 4 <= buf.length; ) {
    const len = parseInt(dec.decode(buf.subarray(i, i + 4)), 16);
    if (!len) { i += 4; continue; } // flush pkt
    const line = dec.decode(buf.subarray(i + 4, i + len)).split('\0')[0].replace(/\n$/, '');
    const [sha, name] = [line.slice(0, 40), line.slice(41)];
    if (/^[0-9a-f]{40}$/.test(sha) && /^(HEAD|refs\/(heads|tags)\/.+|refs\/pull\/\d+\/head)$/.test(name) && !name.endsWith('^{}')) out.push([sha, name]);
    i += len;
  }
  return out;
}

// Raw pack bytes from an upload-pack response: skips the ACK/NAK lines and verifies the pack's
// trailing SHA-1, so a truncated download throws instead of being stored or pushed.
async function* verifiedPack(body: ReadableStream<Uint8Array>, trailingFlush = false) {
  const tailBytes = trailingFlush ? 24 : 20;
  const digest = new crypto.DigestStream('SHA-1');
  const w = digest.getWriter();
  let pending: Uint8Array = new Uint8Array(0); // first partial ACK/NAK lines, then the last 20 bytes (the checksum)
  let started = false;
  for await (const chunk of body) {
    let buf: Uint8Array = concat(pending, chunk);
    while (!started && buf.length >= 4) {
      if (dec.decode(buf.subarray(0, 4)) === 'PACK') { started = true; break; }
      const len = parseInt(dec.decode(buf.subarray(0, 4)), 16);
      if (!(len >= 4)) throw new Error(`bad upload-pack response: ${dec.decode(buf.subarray(0, 200))}`);
      if (buf.length < len) break;
      const line = dec.decode(buf.subarray(4, len));
      if (!/^(ACK|NAK)/.test(line)) throw new Error(`upload-pack: ${line}`);
      buf = buf.subarray(len);
    }
    if (!started) { pending = buf; continue; }
    const out = buf.subarray(0, Math.max(0, buf.length - tailBytes));
    pending = buf.slice(out.length);
    if (out.length) { await w.write(out); yield out; }
  }
  if (trailingFlush) {
    if (pending.length !== 24 || dec.decode(pending.subarray(20)) !== '0000') throw new Error('Missing Git flush after pack');
    pending = pending.subarray(0, 20);
  }
  await w.close();
  if (!started || hex(await digest.digest) !== hex(pending)) throw new Error('pack truncated or corrupt');
  yield pending;
}

// R2 put for a stream of unknown length: one put if small, else multipart with equal-size parts.
export async function putStream(bucket: R2Bucket, key: string, chunks: AsyncIterable<Uint8Array>, opts: R2PutOptions = {}, partSize = 16 << 20) {
  if ((bucket as any)._putBackupStream) return (bucket as any)._putBackupStream(key, chunks, opts);
  let buf = new Uint8Array(partSize), n = 0;
  let upload: R2MultipartUpload | undefined;
  const parts: R2UploadedPart[] = [];
  const flush = async () => {
    upload ??= await bucket.createMultipartUpload(key, opts);
    parts.push(await upload.uploadPart(parts.length + 1, buf.subarray(0, n)));
    buf = new Uint8Array(partSize);
    n = 0;
  };
  try {
    for await (const c of chunks) {
      for (let off = 0; off < c.length; ) {
        const take = Math.min(partSize - n, c.length - off);
        buf.set(c.subarray(off, off + take), n);
        n += take;
        off += take;
        if (n === partSize) await flush();
      }
    }
    if (!upload) return void (await bucket.put(key, buf.subarray(0, n), opts));
    if (n) await flush();
    await upload.complete(parts);
  } catch (e) {
    await upload?.abort();
    throw e;
  }
}

function toStream(chunks: AsyncGenerator<Uint8Array>) {
  return new ReadableStream<Uint8Array>({
    async pull(c) {
      const { value, done } = await chunks.next();
      if (done) c.close();
      else c.enqueue(value);
    },
    cancel: () => void chunks.return(undefined),
  });
}

async function* prepend(head: string, rest: AsyncIterable<Uint8Array>) {
  yield enc.encode(head);
  yield* rest;
}

const pkt = (s: string) => (enc.encode(s).length + 4).toString(16).padStart(4, '0') + s;
export const hex = (b: ArrayBuffer | Uint8Array) => [...new Uint8Array(b)].map((x) => x.toString(16).padStart(2, '0')).join('');
function concat(a: Uint8Array, b: Uint8Array) {
  if (!a.length) return b;
  const out = new Uint8Array(a.length + b.length);
  out.set(a);
  out.set(b, a.length);
  return out;
}
