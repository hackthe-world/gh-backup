// Run: node test.ts
//   Unit checks, then git backups of public GitHub repos into an in-memory R2 (restored and fsck'd).
//   With FORGE_DIR=<checkout of the optional Git forge>: also starts that forge locally (wrangler dev + its
//   Artifacts emulator, like its own e2e) and mirrors real GitHub repos into it: git, issues, pull
//   requests, reviews, discussions, release files, wiki, LFS and renames (GitHub side served by a local
//   `git upload-pack`), metadata, the account.
// Needs network, git, and a GitHub token for API calls: GITHUB_TOKEN, or `gh auth token`.
import assert from 'node:assert/strict';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { createHash, createHmac, generateKeyPairSync } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { forgeName } from './src/forge.ts';
import { backupGit, putStream, pushArtifacts, remote } from './src/git.ts';
import { ghAll, USER_TOKEN_KEY } from './src/github.ts';
import worker, { lease, Lock, scope, verifySignature } from './src/index.ts';
import { applyDelta, scanPack } from './src/pack.ts';
import { run } from './src/sync.ts';
import { putJson } from './src/store.ts';
import { audit } from './src/audit.ts';

const enc = new TextEncoder();
const dec = new TextDecoder();
const publicDrill = process.env.PUBLIC_DRILL === '1';
const TOKEN = publicDrill || process.env.UNIT_ONLY === '1' ? 'unit-test' : process.env.GITHUB_TOKEN ?? execFileSync('gh', ['auth', 'token']).toString().trim();
const FORGE_DIR = process.env.FORGE_DIR;
const git = (...args: string[]) => execFileSync('git', args, { maxBuffer: 1 << 28, env: { ...process.env, GIT_TERMINAL_PROMPT: '0' } }).toString();

// ---- Workers APIs Node lacks, and a fetch we can watch and fake ----

(crypto as any).DigestStream = class extends WritableStream {
  digest: Promise<ArrayBuffer>;
  constructor(alg: string) {
    const h = createHash(alg.replace('-', '').toLowerCase());
    let done!: (b: ArrayBuffer) => void;
    super({ write: (c) => void h.update(c), close: () => done(new Uint8Array(h.digest()).buffer) });
    this.digest = new Promise((r) => (done = r));
  }
};
const realFetch = fetch;
const calls: string[] = [];
const fakes = new Map<string, (req: Request) => Response | Promise<Response>>(); // URL prefix -> handler
globalThis.fetch = (async (input: any, init?: any) => {
  const url = typeof input === 'string' ? input : input.url;
  calls.push(`${init?.method ?? 'GET'} ${url}`);
  for (const [prefix, handler] of fakes) if (url.startsWith(prefix)) return handler(new Request(url, init?.body instanceof ReadableStream ? { ...init, duplex: 'half' } : init));
  // Node (unlike Workers) needs duplex for streamed request bodies
  return realFetch(input, init?.body instanceof ReadableStream ? { ...init, duplex: 'half' } : init);
}) as typeof fetch;

// ---- in-memory R2 and queue ----

const store = new Map<string, Uint8Array>();
const metadata = new Map<string, Record<string, string> | undefined>();
const bytes = async (v: any): Promise<Uint8Array> =>
  typeof v === 'string' ? enc.encode(v) : v instanceof ReadableStream ? new Uint8Array(await new Response(v).arrayBuffer()) : new Uint8Array(v);
const object = (data: Uint8Array) => ({ size: data.length, body: new Response(data).body, text: async () => dec.decode(data), json: async () => JSON.parse(dec.decode(data)), arrayBuffer: async () => data.slice().buffer });
const bucket: any = {
  get: async (k: string) => (store.has(k) ? object(store.get(k)!) : null),
  head: async (k: string) => (store.has(k) ? { size: store.get(k)!.length, customMetadata: metadata.get(k) } : null),
  put: async (k: string, v: any, opts?: any) => {
    store.set(k, await bytes(v));
    metadata.set(k, opts?.customMetadata);
  },
  delete: async (k: string) => void store.delete(k),
  list: async ({ prefix }: { prefix: string }) => ({ objects: [...store.keys()].filter((key) => key.startsWith(prefix)).map((key) => ({ key })), truncated: false }),
  createMultipartUpload: async (k: string) => {
    const parts: Uint8Array[] = [];
    return {
      uploadPart: async (n: number, v: any) => (parts.push(await bytes(v)), { partNumber: n }),
      complete: async () => void store.set(k, new Uint8Array(Buffer.concat(parts))),
      abort: async () => {},
    };
  },
};
const queue: { body: any; delaySeconds?: number }[] = [];
const QUEUE = {
  send: async (body: any, opts?: { delaySeconds?: number }) => void queue.push({ body, ...opts }),
  sendBatch: async (msgs: { body: any }[]) => void queue.push(...msgs),
};
// Durable Object namespace of real Lock instances over in-memory storage.
const locks = new Map<string, Lock>();
const LOCKS = {
  idFromName: (name: string) => name,
  get: (id: string) => {
    if (!locks.has(id)) {
      const kv = new Map<string, unknown>();
      locks.set(id, new Lock({ storage: { get: async (k: string) => kv.get(k), put: async (k: string, v: unknown) => void kv.set(k, v), delete: async (k: string) => kv.delete(k) } } as any));
    }
    return locks.get(id)!;
  },
};
const json = (key: string) => JSON.parse(dec.decode(store.get(key)!));

// A GitHub repository served from a local directory by `git upload-pack` (partial clone filters allowed).
const serveGit = (url: string, dir: string) => fakes.set(url, async (req) => {
  const path = new URL(req.url).pathname;
  const pack = (args: string[], input?: Buffer) => execFileSync('git', ['-c', 'uploadpack.allowFilter=true', 'upload-pack', '--stateless-rpc', ...args, dir], { input, maxBuffer: 1 << 28 });
  if (path.endsWith('/info/refs')) return new Response(Buffer.concat([Buffer.from('001e# service=git-upload-pack\n0000'), pack(['--advertise-refs'])]));
  if (path.endsWith('/git-upload-pack')) return new Response(pack([], Buffer.from(await req.arrayBuffer())));
  return new Response(null, { status: 404 });
});
const commit = (dir: string, files: Record<string, string | null>, message = 'change') => {
  for (const [file, content] of Object.entries(files)) {
    if (content === null) git('-C', dir, 'rm', '-q', file);
    else {
      execFileSync('mkdir', ['-p', join(dir, file, '..')]);
      writeFileSync(join(dir, file), content);
      git('-C', dir, 'add', file);
    }
  }
  git('-C', dir, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', message);
  return git('-C', dir, 'rev-parse', 'HEAD').trim();
};
const lfsPointer = (content: Uint8Array) => {
  const oid = createHash('sha256').update(content).digest('hex');
  return { oid, size: content.length, text: `version https://git-lfs.github.com/spec/v1\noid sha256:${oid}\nsize ${content.length}\n` };
};

// ---- unit checks ----

{
  const data = Uint8Array.from({ length: 1000 }, (_, i) => i % 251);
  async function* chunks() { for (let i = 0; i < data.length; i += 37) yield data.subarray(i, i + 37); }
  await putStream(bucket, 'mp', chunks(), {}, 100);
  assert.deepEqual(store.get('mp'), data, 'multipart upload reassembles exactly');
  store.delete('mp');
}
{
  const body = enc.encode('{"x":1}');
  const good = 'sha256=' + createHmac('sha256', 's3cret').update(body).digest('hex');
  assert.equal(await verifySignature('s3cret', body.buffer, good), true);
  assert.equal(await verifySignature('wrong', body.buffer, good), false);
  assert.equal(await verifySignature('s3cret', body.buffer, null), false);
}
{
  const env: any = { WEBHOOK_SECRET: 's3cret', QUEUE };
  const hook = async (event: string, payload: object, secret = 's3cret') => {
    const b = JSON.stringify(payload);
    const res = await worker.fetch!(new Request('https://x/webhook', { method: 'POST', body: b, headers: {
      'x-github-event': event, 'x-hub-signature-256': 'sha256=' + createHmac('sha256', secret).update(b).digest('hex') } }) as any, env, {} as any);
    return [res.status, queue.splice(0).map((m) => m.body)];
  };
  const r = { installation: { id: 1 }, repository: { full_name: 'a/b' } };
  assert.deepEqual(await hook('push', r, 'nope'), [401, []]);
  assert.deepEqual(await hook('push', r), [202, [{ inst: 1, repo: 'a/b', kind: 'git' }, { inst: 1, repo: 'a/b', kind: 'lfs' }, { inst: 1, repo: 'a/b', kind: 'checks' }]]);
  for (const [event, payload] of [['check_suite', { check_suite: { head_sha: 'c1' } }], ['check_run', { check_run: { head_sha: 'c1' } }], ['status', { sha: 'c1' }]] as const) {
    const before = Date.now();
    const [status, jobs] = await hook(event, { ...r, action: 'completed', ...payload }) as [number, any[]];
    assert.equal(status, 202);
    assert.deepEqual(jobs.map(({ at, ...j }) => (assert.ok(at >= before), j)), [{ inst: 1, repo: 'a/b', kind: 'checks', sha: 'c1' }], `${event}: that commit's checks`);
  }
  assert.deepEqual(await hook('issue_comment', { ...r, issue: { number: 7 } }), [202, [{ inst: 1, repo: 'a/b', kind: 'threads', number: 7 }]]);
  assert.deepEqual(await hook('pull_request', { ...r, pull_request: { number: 8 } }), [202, [{ inst: 1, repo: 'a/b', kind: 'threads', number: 8 }, { inst: 1, repo: 'a/b', kind: 'git' }]]);
  assert.deepEqual(await hook('gollum', r), [202, [{ inst: 1, repo: 'a/b', kind: 'wiki' }]]);
  assert.deepEqual(await hook('label', r), [202, [{ inst: 1, repo: 'a/b', kind: 'meta' }]]);
  assert.deepEqual(await hook('installation', { action: 'created', installation: { id: 2 } }), [202, [{ inst: 2 }]]);
  assert.deepEqual(await hook('repository', { ...r, action: 'renamed' }), [202, [{ inst: 1 }]], 'renames: the sweep matches repository ids');
  assert.deepEqual(await hook('workflow_run', { ...r, workflow_run: { id: 77 } }), [202, [{ inst: 1, repo: 'a/b', kind: 'actions', number: 77 }]]);
  assert.deepEqual(await hook('projects_v2_item', { ...r, organization: { login: 'acme' } }), [202, [{ inst: 1, org: 'acme' }]]);
  assert.deepEqual(await hook('ping', r), [200, []]);
  env.BUCKET = bucket;
  assert.deepEqual(await hook('repository', { ...r, action: 'deleted' }), [200, []]);
  assert.ok([...store.keys()].some((k) => k.startsWith('data/a/b/meta/deleted/')), 'deletion recorded, backups kept');
  store.clear();
  assert.equal((await worker.fetch!(new Request('https://x/') as any, env, {} as any)).status, 404);
}
{
  assert.equal(forgeName('octo/repo'), 'octo.repo');
  assert.equal(forgeName('octo/a--b'), 'octo.a-_b');
  const long = (s: string) => forgeName(`o/${s.repeat(100)}`);
  assert.ok(long('a').length <= 100 && long('a') !== long('b'));
}
{
  // GitHub rate limit: the message comes back after the reset, without spending a retry.
  const key = generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
  fakes.set('https://api.github.com/app/installations/9/', () =>
    new Response('{"message":"API rate limit exceeded"}', { status: 403, headers: { 'x-ratelimit-remaining': '0', 'x-ratelimit-reset': String(Math.floor(Date.now() / 1000) + 600) } }));
  let acked = false;
  const job = { inst: 9, repo: 'a/b', kind: 'git' };
  await worker.queue!({ messages: [{ body: job, ack: () => (acked = true), retry: () => assert.fail('no retry') }] } as any, { APP_ID: '1', APP_PRIVATE_KEY: key, QUEUE, LOCKS } as any, {} as any);
  const [again] = queue.splice(0);
  assert.ok(acked && again.body === job && again.delaySeconds! >= 590 && again.delaySeconds! <= 600, 'rate-limited jobs are re-queued after the reset');
  fakes.clear();

  // One job per scope: a second one waits (re-queued, not failed); the lease is released afterwards.
  const lock = LOCKS.get(scope(job as any));
  assert.equal(await lease(lock, 'other', 60_000), true);
  assert.equal(await lease(lock, 'mine', 60_000), false, 'held by someone else');
  acked = false;
  await worker.queue!({ messages: [{ body: job, ack: () => (acked = true), retry: () => assert.fail('no retry') }] } as any, { QUEUE, LOCKS } as any, {} as any);
  const [waiting] = queue.splice(0);
  assert.ok(acked && waiting.body === job && waiting.delaySeconds! >= 30, 'busy scope: re-queued');
  await lease(lock, 'other', 0);
  assert.equal(await lease(lock, 'mine', 1), true, 'released');
  await new Promise((r) => setTimeout(r, 5));
  assert.equal(await lease(lock, 'other', 60_000), true, 'expired leases can be taken');
  assert.notEqual(scope({ inst: 1, repo: 'A/B', kind: 'git' }), scope({ inst: 1, repo: 'a/b', kind: 'threads' }));
}
{
  // Pack scanning finds LFS pointers through deltas; malformed deltas are rejected.
  const src = enc.encode('hello world');
  const delta = Uint8Array.from([11, 5, 0x91, 6, 5]); // copy 5 bytes from offset 6
  assert.equal(dec.decode(applyDelta(src, delta)!), 'world');
  assert.equal(applyDelta(src, Uint8Array.from([10, 5, 0x91, 6, 5])), null, 'base size mismatch');
  const dir = mkdtempSync(join(tmpdir(), 'ghb-pack-'));
  git('init', '-q', dir);
  const oids = new Set<string>();
  for (let i = 0; i < 12; i++) {
    const p = lfsPointer(enc.encode(`object ${i}`));
    oids.add(p.oid);
    commit(dir, { [`deep/dir${i % 3}/file${i}.bin`]: p.text, [`noise${i}.txt`]: 'x'.repeat(5000 + i) });
    if (i % 2) commit(dir, { [`deep/dir${i % 3}/file${i}.bin`]: null }); // only in history now
  }
  const pack = execFileSync('git', ['-C', dir, 'pack-objects', '--stdout', '--revs', '--delta-base-offset', '--window=50'], { input: 'HEAD\n', maxBuffer: 1 << 28 });
  async function* chunks() { for (let i = 0; i < pack.length; i += 333) yield new Uint8Array(pack.subarray(i, i + 333)); }
  const found = await scanPack(chunks());
  assert.deepEqual(new Set(found.pointers.map((p) => p.oid)), oids, 'every pointer in history, including deleted files and deltas');
  assert.equal(found.partial, false);
  rmSync(dir, { recursive: true, force: true });
}
{
  // ETags: unchanged pages come back 304 and are served from the cache.
  let conditional = 0;
  fakes.set('https://api.github.com/repos/e/t/labels', (req) => {
    if (req.headers.get('if-none-match') === '"v1"') return conditional++, new Response(null, { status: 304 });
    return Response.json([{ name: 'bug' }], { headers: { etag: '"v1"' } });
  });
  assert.deepEqual(await ghAll(TOKEN, '/repos/e/t/labels', { cache: bucket }), [{ name: 'bug' }]);
  assert.deepEqual(await ghAll(TOKEN, '/repos/e/t/labels', { cache: bucket }), [{ name: 'bug' }]);
  assert.equal(conditional, 1, 'second request was conditional');
  fakes.clear();
  store.clear();
}
{
  // Projects queries must declare only variables they use, with the required organization login type.
  await bucket.put(USER_TOKEN_KEY, JSON.stringify({ access_token: TOKEN, expires_at: null }));
  const owners: string[] = [];
  fakes.set('https://api.github.com/', async (req) => {
    if (new URL(req.url).pathname !== '/graphql') return Response.json([]);
    const { query, variables } = await req.json() as any;
    const owner = query.includes('organization(login: $login)') ? 'organization' : 'viewer';
    if (query.includes('projectsV2(')) owners.push(owner);
    if (owner === 'viewer') {
      assert.ok(!query.includes('$login'), 'viewer query has no unused login variable');
      assert.ok(!('login' in variables));
    } else {
      assert.ok(query.includes('$login: String!'), 'organization login is non-null');
      assert.equal(variables.login, 'backup-test');
    }
    return Response.json({ data: { [owner]: { projectsV2: { nodes: [], pageInfo: { hasNextPage: false } } } } });
  });
  await run({ BUCKET: bucket, QUEUE } as any, { account: true });
  await run({ BUCKET: bucket, QUEUE } as any, { inst: 0, org: 'backup-test' }, TOKEN);
  assert.deepEqual(owners, ['viewer', 'organization']);
  assert.deepEqual(json('coverage/account.json').steps.projects, { ok: 0 });
  fakes.clear();
  store.clear();
}
{
  // A timestamp boundary larger than the per-job budget must finish without skips or looping.
  const stamp = '2026-10-14T10:00:00Z';
  const issues = Array.from({ length: 40 }, (_, i) => ({
    number: i + 1, updated_at: stamp, created_at: stamp, state: 'open', title: `Issue ${i + 1}`,
    body: '', user: { login: 'octocat' },
  }));
  fakes.set('https://api.github.com/', (req) => {
    const url = new URL(req.url);
    if (url.pathname === '/repos/backup/cursor/issues') {
      const since = url.searchParams.get('since');
      // Model a strictly-after filter, including the lookback needed to revisit timestamp ties.
      return Response.json(issues.filter((issue) => !since || Date.parse(issue.updated_at) > Date.parse(since)));
    }
    return Response.json([]);
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  await run(env, { inst: 0, repo: 'backup/cursor', kind: 'threads' }, TOKEN);
  assert.equal(queue.length, 1);
  await run(env, queue.splice(0)[0].body, TOKEN);
  assert.equal(queue.length, 0, 'timestamp tie completes in two jobs');
  for (const issue of issues) assert.ok(store.has(`data/backup/cursor/threads/${issue.number}/${stamp}.json`));
  await run(env, { inst: 0, repo: 'backup/cursor', kind: 'threads' }, TOKEN);
  assert.equal(queue.length, 0, 'unchanged timestamp boundary stays complete');

  let description = 'first';
  let linkedReads = 0;
  fakes.set('https://api.github.com/', (req) => {
    const path = new URL(req.url).pathname;
    if (path === '/repos/backup/cursor/hooks') return Response.json({ message: 'Resource not accessible by integration' }, { status: 403 });
    if (path === '/repos/backup/cursor/stargazers') {
      if (req.headers.get('authorization') !== 'Bearer linked-test') return Response.json({ message: 'Resource not accessible by integration' }, { status: 403 });
      linkedReads++; return Response.json([{ user: { login: 'starrer' }, starred_at: stamp }]);
    }
    return Response.json(path === '/repos/backup/cursor' ? { description } : []);
  });
  await run(env, { inst: 0, repo: 'backup/cursor', kind: 'meta' }, TOKEN);
  await bucket.put('auth/github-user-token.json', JSON.stringify({ access_token: 'linked-test', expires_at: null }));
  description = 'second';
  await run(env, { inst: 0, repo: 'backup/cursor', kind: 'meta' }, TOKEN);
  const versions = [...store.keys()].filter((key) => key.startsWith('history/data/backup/cursor/meta/repository.json/'));
  assert.equal(versions.length, 2, 'both observed metadata versions survive');
  assert.deepEqual(versions.map((key) => JSON.parse(dec.decode(store.get(key)!)).description).sort(), ['first', 'second']);
  const steps = json('coverage/repos/backup/cursor/meta.json').steps;
  assert.match(steps.hooks.unavailable, /403 .*not accessible/, 'coverage says what the app may not read, and why');
  assert.deepEqual(steps.labels, { ok: 0 });
  assert.equal(linkedReads, 1);
  assert.deepEqual(steps.stargazers, { ok: 1 });
  assert.equal(json('data/backup/cursor/meta/stargazers.json')[0].user.login, 'starrer');
  assert.ok(!Object.values(steps).some((v: any) => v.error), 'no failed steps');
  await worker.scheduled!({} as any, { APP_ID: '' } as any, {} as any);
  assert.equal(queue.length, 0, 'unconfigured app stays idle');
  fakes.clear();
  store.clear();
}
{
  // Metadata steps resume after a rate limit instead of starting over.
  let labels = 0, limited = false;
  fakes.set('https://api.github.com/', (req) => {
    const path = new URL(req.url).pathname;
    if (path === '/repos/r/s/labels') labels++;
    if (path === '/repos/r/s/branches' && !limited) {
      limited = true;
      return Response.json({}, { status: 403, headers: { 'x-ratelimit-remaining': '0', 'x-ratelimit-reset': String(Math.floor(Date.now() / 1000) + 60) } });
    }
    return Response.json(path === '/repos/r/s' ? {} : []);
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  await assert.rejects(run(env, { inst: 0, repo: 'r/s', kind: 'meta' }, TOKEN), /rate limit/);
  await run(env, { inst: 0, repo: 'r/s', kind: 'meta' }, TOKEN);
  assert.equal(labels, 1, 'steps before the rate limit are not repeated');
  assert.ok(json('coverage/repos/r/s/meta.json').steps.branches.ok !== undefined);
  fakes.clear();
  store.clear();
}
{
  // Attachments: the signed URL from the rendered body works where the plain link doesn't (private repos).
  const uuid = '0b9e4b1c-1111-4222-8333-944455556666';
  const image = enc.encode('png bytes');
  const issue = {
    number: 3, updated_at: '2026-10-14T10:00:00Z', created_at: '2026-10-14T10:00:00Z', state: 'open', title: 'Pic', user: { login: 'octocat' },
    body: `look ![x](https://github.com/user-attachments/assets/${uuid})`,
    body_html: `<img src="https://private-user-images.githubusercontent.com/1/2-${uuid}.png?jwt=abc&amp;x=1">`,
  };
  fakes.set('https://private-user-images.githubusercontent.com/', (req) => (new URL(req.url).searchParams.get('jwt') === 'abc' ? new Response(image, { headers: { 'content-type': 'image/png' } }) : new Response(null, { status: 404 })));
  fakes.set('https://github.com/user-attachments/', () => new Response(null, { status: 404 }));
  fakes.set('https://api.github.com/', (req) => {
    const path = new URL(req.url).pathname;
    if (path === '/repos/a/att/issues/3') return Response.json(issue);
    if (path === '/repos/a/att/issues/4' || path === '/repos/a/att/pulls/4') return Response.json({ message: 'Not Found' }, { status: 404 });
    return Response.json([]);
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  await run(env, { inst: 0, repo: 'a/att', kind: 'threads', number: 3 }, TOKEN);
  assert.deepEqual(store.get(`data/a/att/attachments/${uuid}`), image, 'attachment stored');
  const saved = json('data/a/att/threads/3/2026-10-14T10:00:00Z.json');
  assert.ok(!('body_html' in saved.issue), 'rendered HTML (expiring URLs) not kept');
  await run(env, { inst: 0, repo: 'a/att', kind: 'threads', number: 4 }, TOKEN);
  assert.ok(store.has('data/a/att/threads/4/gone.json'), 'deleted/transferred thread recorded');
  fakes.clear();
  store.clear();
}
{
  // Actions: completed runs with jobs, logs and artifacts; unfinished runs are picked up once they finish.
  const zip = enc.encode('PK zip');
  const runs = [
    { id: 11, status: 'in_progress', run_attempt: 1, updated_at: 't1' },
    { id: 10, status: 'completed', run_attempt: 2, updated_at: 't0' },
  ];
  fakes.set('https://blob.example/', () => new Response(zip));
  fakes.set('https://api.github.com/', (req) => {
    const path = new URL(req.url).pathname;
    if (path === '/repos/a/act/actions/runs') return Response.json({ total_count: 2, workflow_runs: runs });
    if (path.includes('/actions/') && (/\/logs$/.test(path) || /\/zip$/.test(path))) assert.equal(req.headers.get('accept'), 'application/vnd.github+json', 'Actions download endpoints reject octet-stream Accept');
    if (path === '/repos/a/act/actions/runs/11') return Response.json(runs[0]);
    if (path === '/repos/a/act/actions/runs/10/attempts/1') return Response.json({ ...runs[1], run_attempt: 1 });
    if (/\/jobs$/.test(path)) return Response.json({ total_count: 1, jobs: [{ id: 1, name: 'build' }] });
    if (/\/logs$/.test(path)) return path.includes('/runs/10/') ? new Response(null, { status: 302, headers: { location: 'https://blob.example/logs' } }) : new Response(null, { status: 410 });
    if (/\/runs\/\d+\/artifacts$/.test(path)) return Response.json({ total_count: 2, artifacts: [{ id: 5, expired: false }, { id: 6, expired: true }] });
    if (path === '/repos/a/act/actions/artifacts/5/zip') return new Response(null, { status: 302, headers: { location: 'https://blob.example/a5' } });
    return Response.json([]);
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  await bucket.put('state/a/act/actions.json', JSON.stringify({ newest: 10, pending: [] }));
  await run(env, { inst: 0, repo: 'a/act', kind: 'actions' }, TOKEN);
  const archived = json('data/a/act/actions/runs/10/attempt-2.json');
  assert.equal(archived.jobs[0].name, 'build');
  assert.equal(archived.logs, 'stored');
  assert.equal(json('data/a/act/actions/runs/10/attempt-1.json').run.run_attempt, 1, 'earlier workflow attempts are archived too');
  assert.deepEqual(store.get('data/a/act/actions/runs/10/attempt-2-logs.zip'), zip);
  assert.deepEqual(archived.artifacts.map((a: any) => a.backup), ['stored', 'expired at GitHub']);
  assert.ok(store.has('data/a/act/actions/artifacts/5.zip'));
  assert.ok(!store.has('data/a/act/actions/runs/11/attempt-1.json'), 'unfinished run waits');
  runs[0].status = 'completed';
  runs[0].updated_at = 't2';
  await run(env, { inst: 0, repo: 'a/act', kind: 'actions' }, TOKEN);
  assert.match(json('data/a/act/actions/runs/11/attempt-1.json').logs, /unavailable at GitHub: 410/, 'expired logs are recorded as such');
  assert.deepEqual(json('state/a/act/actions.json'), { newest: 11, pending: [], attemptsVersion: 1 });
  fakes.clear();
  store.clear();
}
{
  // Packages: container images (manifests and blobs) come from ghcr.io.
  const layer = enc.encode('layer bytes');
  fakes.set('https://ghcr.io/token', () => Response.json({ token: 'reg' }));
  fakes.set('https://ghcr.io/v2/acme/img/manifests/sha256:idx', () => Response.json({ manifests: [{ digest: 'sha256:m1' }] }));
  fakes.set('https://ghcr.io/v2/acme/img/manifests/sha256:m1', () => Response.json({ config: { digest: 'sha256:c' }, layers: [{ digest: 'sha256:l' }] }));
  fakes.set('https://ghcr.io/v2/acme/img/blobs/', (req) => (req.headers.get('authorization') === 'Bearer reg' ? new Response(null, { status: 307, headers: { location: 'https://blob.example/x' } }) : new Response(null, { status: 401 })));
  fakes.set('https://blob.example/', () => new Response(layer));
  fakes.set('https://api.github.com/', (req) => {
    const url = new URL(req.url);
    if (url.pathname === '/orgs/acme/packages') return Response.json(url.searchParams.get('package_type') === 'container' ? [{ name: 'img', owner: { login: 'acme' } }] : []);
    if (url.pathname === '/orgs/acme/packages/container/img/versions') return Response.json(url.searchParams.get('state') === 'active' ? [{ name: 'sha256:idx', metadata: { container: { tags: ['latest'] } } }] : []);
    if (url.pathname === '/graphql') return Response.json({ data: { organization: { projectsV2: { nodes: [], pageInfo: { hasNextPage: false } } } } });
    return Response.json([]);
  });
  await run({ BUCKET: bucket, QUEUE, CLASSIC_TOKEN: 'pat' } as any, { inst: 0, org: 'acme' }, TOKEN);
  assert.deepEqual(store.get('packages/container/blobs/sha256:l'), layer);
  assert.ok(store.has('packages/container/acme/img/manifests/sha256:m1'));
  assert.match(json('coverage/orgs/acme.json').steps.packages.ok['container/img'], /1 versions, 2 new blobs/);
  fakes.clear();
  store.clear();
}
{
  // Sweeps notice renames by repository id.
  let name = 'a/old';
  fakes.set('https://api.github.com/installation/repositories', () => Response.json({ repositories: [{ id: 5, full_name: name, owner: { login: 'a', type: 'User' } }] }));
  const env = { BUCKET: bucket, QUEUE } as any;
  await run(env, { inst: 1 }, TOKEN);
  name = 'a/new';
  await run(env, { inst: 1 }, TOKEN);
  assert.equal(json('data/a/new/meta/renamed-from.json').from, 'a/old');
  assert.equal(json('data/a/old/meta/renamed-to.json').to, 'a/new');
  assert.ok(queue.splice(0).some((m) => m.body.repo === 'a/new' && m.body.kind === 'actions'));
  fakes.clear();
  store.clear();
}
{
  // Checks: every commit reachable from any ref (an old branch merged in, an annotated tag), paged CI
  // results in full, budgeted by the REST quota, unfinished results rechecked, webhook duplicates skipped.
  const dir = mkdtempSync(join(tmpdir(), 'ghb-checks-'));
  git('init', '-q', '-b', 'main', dir);
  const main: string[] = [];
  for (let i = 0; i < 110; i++) main.push(commit(dir, { 'f.txt': String(i) }));
  git('-C', dir, 'checkout', '-q', '-b', 'side', main[5]);
  const side = [commit(dir, { 's.txt': '1' }), commit(dir, { 's.txt': '2' })];
  git('-C', dir, 'checkout', '-q', 'main');
  git('-C', dir, '-c', 'user.name=t', '-c', 'user.email=t@t', 'merge', '-q', '--no-ff', '-m', 'merge', 'side');
  git('-C', dir, 'branch', '-q', '-D', 'side'); // its commits are only reachable through the merge
  git('-C', dir, '-c', 'user.name=t', '-c', 'user.email=t@t', 'tag', '-a', 'v1', '-m', 'v1', main[3]);
  const reachable = () => new Set(git('-C', dir, 'rev-list', '--all').trim().split('\n'));
  serveGit('https://github.com/ck/repo.git', dir);

  // CI on every 10th commit and the side branch; one still running.
  const ci = new Map<string, { running: boolean }>([...main.filter((_, i) => i % 10 === 0), side[1]].map((c) => [c, { running: false }]));
  ci.get(main[20])!.running = true;
  const rollup = (c: string) => (ci.has(c) ? { checkSuites: { totalCount: 2 }, statusCheckRollup: { state: ci.get(c)!.running ? 'PENDING' : 'SUCCESS' } } : { checkSuites: { totalCount: 0 }, statusCheckRollup: null });
  let restLeft = 1000, forbid = false, historyQueries = 0;
  const limits = (resource: string, left: number) => ({ 'x-ratelimit-limit': '5000', 'x-ratelimit-remaining': String(left), 'x-ratelimit-resource': resource });
  fakes.set('https://api.github.com/', async (req) => {
    const url = new URL(req.url);
    if (url.pathname === '/graphql') {
      if (forbid) return Response.json({ data: null, errors: [{ type: 'FORBIDDEN', message: 'Resource not accessible by integration' }] });
      const { query, variables } = await req.json() as any;
      const headers = limits('graphql', 4000);
      if (query.includes('history(first: 100)')) {
        historyQueries++;
        if (git('-C', dir, 'cat-file', '-t', variables.oid).trim() === 'tag') return Response.json({ data: { repository: { object: { target: { oid: git('-C', dir, 'rev-parse', `${variables.oid}^{}`).trim() } } } } }, { headers });
        const nodes = git('-C', dir, 'rev-list', '--max-count=100', '--parents', variables.oid).trim().split('\n').map((line) => {
          const [oid, ...parents] = line.split(' ');
          return { oid, committedDate: '2020-01-01T00:00:00Z', parents: { nodes: parents.map((p) => ({ oid: p })) }, ...rollup(oid) };
        });
        return Response.json({ data: { repository: { object: { history: { nodes } } } } }, { headers });
      }
      const repository = Object.fromEntries([...query.matchAll(/(c\d+): object\(oid: "([0-9a-f]{40})"\)/g)].map(([, alias, oid]) => [alias, rollup(oid)]));
      return Response.json({ data: { repository } }, { headers });
    }
    const headers = limits('core', restLeft);
    const m = url.pathname.match(/^\/repos\/ck\/repo\/(?:commits\/([0-9a-f]{40})\/(check-suites|check-runs|statuses)|check-runs\/(\d+)\/annotations)$/);
    if (!m) return Response.json([], { headers });
    if (m[3]) return Response.json([{ message: 'a' }, { message: 'b' }], { headers });
    const running = ci.get(m[1])?.running;
    if (m[2] === 'check-suites') return Response.json({ total_count: 2, check_suites: [{ id: 1, status: running ? 'in_progress' : 'completed' }, { id: 2, status: 'queued', latest_check_runs_count: 0 }] }, { headers });
    if (m[2] === 'statuses') return Response.json([{ context: 'ci', state: running ? 'pending' : 'success' }, { context: 'ci', state: 'pending' }], { headers });
    // 150 runs, in pages, on main[0]; run 1 has annotations
    const runs = Array.from({ length: m[1] === main[0] ? 150 : 1 }, (_, i) => ({ id: i + 1, status: running ? 'in_progress' : 'completed', output: { annotations_count: i ? 0 : 2 } }));
    const page = Number(url.searchParams.get('page') ?? 1);
    const link = page * 100 < runs.length ? { link: `<${url.origin}${url.pathname}?filter=all&per_page=100&page=${page + 1}>; rel="next"` } : {};
    return Response.json({ total_count: runs.length, check_runs: runs.slice((page - 1) * 100, page * 100) }, { headers: { ...headers, ...link } });
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  const T = 'checks-token';
  const job = { inst: 0, repo: 'ck/repo', kind: 'checks' } as const;
  const stored = () => new Set([...store.keys()].filter((k) => k.startsWith('data/ck/repo/checks/')).map((k) => k.split('/').pop()!.replace('.json', '')));

  await run(env, job, T); // REST quota at 20%: walks everything, fetches one commit, leaves the rest for later
  let cov = json('coverage/repos/ck/repo/checks.json');
  assert.equal(cov.stoppedBy, 'core quota below 30%');
  assert.equal(cov.fetchedNow, 1);
  assert.equal(queue.length, 0, 'out of quota: no immediate follow-up, the hourly sweep continues');
  restLeft = 4000;
  await run(env, job, T);
  cov = json('coverage/repos/ck/repo/checks.json');
  const tag = git('-C', dir, 'rev-parse', 'v1').trim();
  assert.deepEqual(new Set(json('state/ck/repo/checks.json').known), new Set([...reachable(), tag]), 'every reachable commit walked, incl. merged-in and tagged ones');
  assert.deepEqual(stored(), new Set(ci.keys()), 'checks of exactly the commits that have CI');
  assert.equal(cov.toFetch, 0);
  assert.equal(cov.walkComplete, true);
  const first = json(`data/ck/repo/checks/${main[0]}.json`);
  assert.equal(first.runs.length, 150, 'every page of check runs');
  assert.deepEqual(first.annotations, { 1: [{ message: 'a' }, { message: 'b' }] });
  assert.equal(first.statuses.length, 2);
  assert.deepEqual(Object.keys(json('state/ck/repo/checks.json').pending), [main[20]], 'running checks are watched');

  // The running one finishes: rechecked when due, fetched again, no longer watched; nothing new is walked.
  ci.get(main[20])!.running = false;
  const st = json('state/ck/repo/checks.json');
  st.pending[main[20]][1] = 0;
  await bucket.put('state/ck/repo/checks.json', JSON.stringify(st));
  historyQueries = 0;
  await run(env, job, T);
  assert.equal(historyQueries, 0);
  assert.deepEqual(json('state/ck/repo/checks.json').pending, {});
  assert.equal(json(`data/ck/repo/checks/${main[20]}.json`).runs[0].status, 'completed');
  assert.equal([...store.keys()].filter((k) => k.startsWith(`history/data/ck/repo/checks/${main[20]}.json/`)).length, 2, 'both versions kept');

  // Webhooks: events older than the last fetch are skipped; newer ones fetch that commit.
  calls.length = 0;
  await run(env, { ...job, sha: main[10], at: Date.now() - 60e3 }, T);
  assert.equal(calls.length, 0, 'already covered');
  await run(env, { ...job, sha: main[10], at: Date.now() }, T);
  assert.ok(calls.some((c) => c.includes(`/commits/${main[10]}/check-runs`)));

  // Permission missing: recorded, and the new commit is still walked once it's granted.
  const pushed = commit(dir, { 'f.txt': 'new' });
  ci.set(pushed, { running: true });
  forbid = true;
  await run(env, job, T);
  assert.match(json('coverage/repos/ck/repo/checks.json').unavailable, /not accessible.*Checks and Commit statuses/);
  forbid = false;
  historyQueries = 0;
  await run(env, job, T);
  assert.equal(historyQueries, 1, 'only the new commit is walked');
  assert.ok(stored().has(pushed));
  assert.ok(pushed in json('state/ck/repo/checks.json').pending);
  rmSync(dir, { recursive: true, force: true });
  fakes.clear();
  store.clear();
}
{
  // Webhook deliveries: every page, each delivery stored once; ones that expire before they're read are noted.
  const deliveries = Array.from({ length: 150 }, (_, i) => ({ id: 1149 - i, event: 'push' })); // newest first
  let details = 0;
  fakes.set('https://api.github.com/', (req) => {
    const url = new URL(req.url);
    if (url.pathname === '/repos/d/h/hooks') return Response.json([{ id: 7 }]);
    if (url.pathname === '/repos/d/h/hooks/7/deliveries') {
      const cursor = Number(url.searchParams.get('cursor') ?? 0);
      const link = cursor + 100 < deliveries.length ? { link: `<https://api.github.com/repos/d/h/hooks/7/deliveries?per_page=100&cursor=${cursor + 100}>; rel="next"` } : undefined;
      return Response.json(deliveries.slice(cursor, cursor + 100), { headers: link });
    }
    const id = Number(url.pathname.match(/^\/repos\/d\/h\/hooks\/7\/deliveries\/(\d+)$/)?.[1]);
    if (id) return details++, id === 1003 ? Response.json({ message: 'Not Found' }, { status: 404 }) : Response.json({ id, request: { headers: {}, payload: { ref: 'refs/heads/main' } } });
    return Response.json(url.pathname === '/repos/d/h' ? {} : []);
  });
  const env = { BUCKET: bucket, QUEUE } as any;
  await run(env, { inst: 0, repo: 'd/h', kind: 'meta' }, TOKEN);
  const meta = json('coverage/repos/d/h/meta.json');
  assert.deepEqual(meta.steps['hook-deliveries'].ok, { 7: { listed: 150, stored: 149, expiredBeforeFetch: [1003] } });
  assert.equal(json('data/d/h/meta/hook-deliveries/7/1149.json').request.payload.ref, 'refs/heads/main');
  assert.ok(meta.notCollected['Codespaces contents'], 'coverage names what is not collected');
  deliveries.unshift({ id: 1150, event: 'push' });
  details = 0;
  await run(env, { inst: 0, repo: 'd/h', kind: 'meta' }, TOKEN);
  assert.equal(details, 1, 'only the new delivery is fetched');
  fakes.clear();
  store.clear();
}
{
  // The account: the App's own webhook deliveries (App JWT); notifications with the classic token only.
  const key = generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
  await bucket.put(USER_TOKEN_KEY, JSON.stringify({ access_token: 'user-token', expires_at: null }));
  fakes.set('https://api.github.com/', async (req) => {
    const url = new URL(req.url);
    const auth = req.headers.get('authorization')!;
    if (url.pathname === '/app/hook/deliveries') return new Response(auth.startsWith('Bearer ey') ? '[{"id":3848686963531972601}]' : '[]', { status: auth.startsWith('Bearer ey') ? 200 : 401 });
    if (url.pathname === '/app/hook/deliveries/3848686963531972601') {
      assert.equal(url.search, '', 'delivery detail endpoint rejects per_page');
      return new Response('{"id":3848686963531972601,"request":{"payload":{}}}');
    }
    if (url.pathname === '/notifications') return auth === 'Bearer classic' ? Response.json([{ id: '42', updated_at: 't' }]) : Response.json({ message: 'Resource not accessible by integration' }, { status: 403 });
    if (url.pathname === '/graphql') {
      const { query } = await req.json() as any;
      return Response.json({ data: { viewer: query.includes('projectsV2') ? { projectsV2: { nodes: [], pageInfo: { hasNextPage: false } } } : {} } });
    }
    return Response.json([]);
  });
  const env = { BUCKET: bucket, QUEUE, APP_ID: '1', APP_PRIVATE_KEY: key } as any;
  await bucket.put('state/deliveries/app/hook-deliveries.json', JSON.stringify({ last: '3848686963531972700' }));
  await run(env, { account: true });
  let steps = json('coverage/account.json').steps;
  assert.deepEqual(steps['app-webhook-deliveries'].ok, { listed: 1, stored: 1 });
  assert.ok(store.has('app/hook-deliveries/3848686963531972601.json'), 'large delivery IDs are fetched and saved without rounding');
  assert.match(steps.notifications.unavailable, /403.*classic-PAT only/, 'says exactly why notifications are missing');
  assert.ok(json('coverage/account.json').notCollected["your issues, pull requests and comments in other people's repositories"]);
  env.CLASSIC_TOKEN = 'classic';
  calls.length = 0;
  await run(env, { account: true });
  steps = json('coverage/account.json').steps;
  assert.deepEqual(steps.notifications, { ok: 1 });
  assert.ok(store.has('account/notifications/42.json'));
  await run(env, { account: true });
  assert.ok(calls.some((c) => /\/notifications\?all=true&since=/.test(c)), 'then only what changed since');
  fakes.clear();
  store.clear();
}
{
  // Direct Artifacts backup: verify incremental refs, preserved force-push tips, historical seeding,
  // source ownership and short-lived credentials without exercising the abandoned forge.
  const A = 'a'.repeat(40), B = 'b'.repeat(40), C = 'c'.repeat(40), D = 'd'.repeat(40);
  const pkt = (s: string) => (enc.encode(s).length + 4).toString(16).padStart(4, '0') + s;
  const refs = new Map<string, string>();
  const advertisement = () => pkt('# service=git-upload-pack\n') + '0000' + [...refs].map(([r, sha]) => pkt(`${sha} ${r}\0report-status\n`)).join('') + '0000';
  const header = Buffer.from('5041434b0000000200000000', 'hex');
  const pack = Buffer.concat([header, createHash('sha1').update(header).digest()]);
  let pushes = 0, created = false, description = 'GitHub backup: https://source.example/r.git';
  const revoked: string[] = [];
  fakes.set('https://source.example/', () => new Response(pack));
  fakes.set('https://artifact.example/', async req => {
    assert.equal(req.headers.get('authorization'), 'Bearer private-short-lived');
    if (req.method === 'GET') return new Response(advertisement());
    const data = new Uint8Array(await req.arrayBuffer());
    let offset = 0;
    for (;;) {
      const n = parseInt(dec.decode(data.subarray(offset, offset + 4)), 16);
      if (!n) break;
      const line = dec.decode(data.subarray(offset + 4, offset + n)).split('\0')[0].trim();
      const [, sha, ref] = line.split(' ');
      refs.set(ref, sha); offset += n;
    }
    pushes++;
    return new Response(pkt('unpack ok\n') + '0000');
  });
  const ARTIFACTS = {
    create: async () => { if (created) throw { code: 'ALREADY_EXISTS' }; created = true; return { token: 'initial' }; },
    get: async () => ({ [Symbol.dispose]() {}, info: async () => ({ id: 'artifact-id', description, remote: 'https://artifact.example/r.git' }),
      createToken: async () => ({ id: 'short-token', plaintext: 'private-short-lived' }), revokeToken: async (t: string) => { revoked.push(t); return true; } }),
  };
  await bucket.put('repos/a/r/old.bundle', Buffer.concat([Buffer.from(`# v2 git bundle\n${C} refs/heads/deleted\n\n`), pack]));
  const env = { BUCKET: bucket, ARTIFACTS } as any;
  const src = remote('https://source.example/r.git');
  const adv = { head: 'main', refs: [[A, 'refs/heads/main'], [B, 'refs/pull/1/head']] as [string, string][] };
  await pushArtifacts(env, 'a/r', 'https://source.example/r.git', src, adv, 'one');
  assert.equal(refs.get(`refs/tags/__gh_backup/${C}`), C, 'older R2-only history migrated');
  assert.equal(refs.get('refs/pull/1/head'), B);
  const initialPushes = pushes;
  await pushArtifacts(env, 'a/r', 'https://source.example/r.git', src, adv, 'one');
  assert.equal(pushes, initialPushes, 'unchanged refs do not push another pack');
  await pushArtifacts(env, 'a/r', 'https://source.example/r.git', src, { head: 'main', refs: [[D, 'refs/heads/main']] }, 'two');
  assert.equal(refs.get('refs/heads/main'), D);
  assert.equal(refs.get(`refs/tags/__gh_backup/${A}`), A, 'force-pushed commits retained');
  assert.equal(refs.get(`refs/tags/__gh_backup/${B}`), B, 'deleted refs retain history');
  assert.ok(revoked.includes('initial') && revoked.filter(t => t === 'short-token').length === 3);
  assert.equal(json('coverage/artifacts/a/r.json').verified, true);
  description = 'unrelated repository';
  await assert.rejects(pushArtifacts(env, 'a/r', 'https://source.example/r.git', src, adv, 'one'), /source ownership mismatch/);
  fakes.clear(); store.clear();
}
{
  const line = '# service=git-upload-pack\n';
  fakes.set('https://failed-source.example/', () => new Response((line.length + 4).toString(16).padStart(4, '0') + line + '00000000'));
  await bucket.put('coverage/artifacts/a/failure.json', JSON.stringify({ verified: true }));
  const env = { BUCKET: bucket, ARTIFACTS: { create: async () => { throw new Error('service unavailable'); } } } as any;
  await assert.rejects(backupGit(env, 'a/failure', 'https://failed-source.example/r.git', undefined), /service unavailable/);
  assert.equal(json('coverage/artifacts/a/failure.json').verified, false, 'a failed refresh must invalidate stale successful Artifacts coverage');
  assert.match(json('coverage/artifacts/a/failure.json').error, /service unavailable/);
  assert.ok(store.has(json('state/a/failure.json').key), 'R2 fallback retained on Artifacts failure');
  const snapshot = json('state/a/failure.json').key, refsHash = createHash('sha256').update('').digest('hex');
  await bucket.put(snapshot, '', { customMetadata: { refsHash } });
  const exception = { source: 'https://failed-source.example/r.git', refsHash, snapshot, blobBytes: 48000000, reason: 'blob exceeds platform limit' };
  await bucket.put('state/artifacts-unsupported/a/failure.json', JSON.stringify(exception));
  const result = await backupGit(env, 'a/failure', exception.source, undefined);
  assert.equal(result!.artifacts.unsupported, true);
  assert.equal(json('coverage/artifacts/a/failure.json').error, undefined);
  await bucket.put('state/artifacts-unsupported/a/failure.json', JSON.stringify({ ...exception, refsHash: 'old-ref-set' }));
  await assert.rejects(backupGit(env, 'a/failure', exception.source, undefined), /service unavailable/, 'a stale exception cannot bypass a new Artifacts attempt');
  env.ARTIFACTS.create = async () => { throw new Error('ERR artifacts_git_receive_pack_object_too_large'); };
  assert.equal((await backupGit(env, 'a/failure', exception.source, undefined))!.artifacts.unsupported, true);
  assert.equal(json('state/artifacts-unsupported/a/failure.json').code, 'artifacts_git_receive_pack_object_too_large');
  env.ARTIFACTS.create = async () => { throw new Error('must not retry a known unsupported unchanged ref set'); };
  assert.equal((await backupGit(env, 'a/failure', exception.source, undefined))!.artifacts.unsupported, true);
  fakes.clear(); store.clear(); metadata.clear();
}
console.log('ok unit');
if (process.env.UNIT_ONLY === '1') process.exit(0);

// ---- git: R2 bundles restore with full history, including pull request heads ----

const tmp = mkdtempSync(join(tmpdir(), 'ghb-test-'));
const env: any = { BUCKET: bucket, QUEUE, FORGE_ORIGIN: 'http://localhost:8787', FORGE_OWNER: 'alice', FORGE_OWNER_TYPE: 'user' };
const refLines = (lines: string) => lines.split('\n').filter((l) => /\trefs\/(heads\/|tags\/[^^]*$|pull\/\d+\/head$)/.test(l)).sort();
const githubRefs = (repo: string) => refLines(git('ls-remote', `https://github.com/${repo}`));
const localRefs = (dir: string) => refLines(git('-C', dir, 'for-each-ref', '--format=%(objectname)\t%(refname)'));

for (const repo of ['Betree/magicblue', 'sindresorhus/is']) {
  if (publicDrill) await backupGit(env, repo, `https://github.com/${repo}.git`, undefined);
  else await run(env, { inst: 0, repo, kind: 'git' }, TOKEN);
  const { key } = JSON.parse(dec.decode(store.get(`state/${repo}.json`)));
  const file = join(tmp, `${repo.replace('/', '_')}.bundle`);
  writeFileSync(file, store.get(key)!);
  const clone = join(tmp, `${repo.replace('/', '_')}-restored`);
  git('clone', '-q', '--mirror', file, clone);
  git('-C', clone, 'fsck', '--full');
  assert.deepEqual(localRefs(clone), githubRefs(repo), `${repo}: bundle has every branch, tag and pull request head`);
  const before = store.size;
  if (publicDrill) await backupGit(env, repo, `https://github.com/${repo}.git`, undefined);
  else await run(env, { inst: 0, repo, kind: 'git' }, TOKEN);
  assert.equal(store.size, before, `${repo}: unchanged refs make no new snapshot`);
  console.log(`ok git ${repo}`);
}
if (publicDrill) { rmSync(tmp, { recursive: true, force: true }); process.exit(0); }

{
  // Checks against GitHub itself: the GraphQL walk reaches exactly the commits the bundle has (every
  // branch, tag and pull request head), and the commits with CI results are fetched over REST.
  const repo = 'Betree/magicblue';
  await run(env, { inst: 0, repo, kind: 'checks' }, TOKEN);
  const clone = join(tmp, 'Betree_magicblue-restored');
  const tags = git('-C', clone, 'for-each-ref', '--format=%(objecttype) %(objectname)', 'refs/tags').split('\n').filter((l) => l.startsWith('tag ')).map((l) => l.slice(4));
  const commits = git('-C', clone, 'rev-list', '--all').trim().split('\n');
  assert.deepEqual(new Set(json(`state/${repo}/checks.json`).known), new Set([...commits, ...tags]), 'walk == git rev-list --all');
  const cov = json(`coverage/repos/${repo}/checks.json`);
  assert.ok(cov.walkComplete && cov.toFetch === 0, JSON.stringify(cov));
  const withCi = [...store.keys()].filter((k) => k.startsWith(`data/${repo}/checks/`));
  console.log(`ok checks ${repo}: ${cov.commits} commits walked, ${withCi.length} with CI results stored`);
  // One commit with CI (as a check_suite webhook would ask for it): suites, every run, statuses.
  const sha = git('ls-remote', 'https://github.com/sindresorhus/is', 'refs/heads/main').split('\t')[0];
  await run(env, { inst: 0, repo: 'sindresorhus/is', kind: 'checks', sha, at: 0 }, TOKEN);
  const got = json(`data/sindresorhus/is/checks/${sha}.json`);
  assert.ok(got.suites.length && got.runs.length && Array.isArray(got.statuses), 'real check suites and runs');
  console.log(`ok checks sindresorhus/is@${sha.slice(0, 7)}: ${got.suites.length} suites, ${got.runs.length} runs, ${got.statuses.length} statuses`);
}

if (!FORGE_DIR) {
  rmSync(tmp, { recursive: true, force: true });
  console.log('all ok (set FORGE_DIR to also test mirroring into the forge)');
  process.exit(0);
}

// ---- the forge, for real: wrangler dev --env dev + Artifacts emulator ----

const forgeState = mkdtempSync(join(tmpdir(), 'ghb-forge-'));
const wrangler = join(FORGE_DIR, 'node_modules/.bin/wrangler');
const children: ChildProcess[] = [];
process.on('exit', () => children.forEach((c) => c.kill()));
children.push(spawn(process.execPath, [join(FORGE_DIR, 'test/emulator/artifacts-server.ts'), '8790', join(forgeState, 'artifacts')], { stdio: 'ignore' }));
execFileSync(wrangler, ['d1', 'migrations', 'apply', 'DB', '--env', 'dev', '--local', '--persist-to', join(forgeState, 'wrangler')], { cwd: FORGE_DIR, stdio: 'pipe' });
const dev = spawn(wrangler, ['dev', '--env', 'dev', '--port', '8787', '--persist-to', join(forgeState, 'wrangler'), '--show-interactive-dev-session=false'], { cwd: FORGE_DIR, stdio: ['ignore', 'pipe', 'pipe'] });
children.push(dev);
let devLog = '';
dev.stdout!.on('data', (c) => (devLog += c));
dev.stderr!.on('data', (c) => (devLog += c));
for (let i = 0; !(await realFetch('http://localhost:8787/health').then((r) => r.ok, () => false)); i++) {
  if (i > 120) throw new Error(`forge did not start:\n${devLog}`);
  await new Promise((r) => setTimeout(r, 500));
}
Object.assign(env, { FORGE_TOKEN: 'alice-token' });
const forgeApi = async (path: string) => {
  const res = await realFetch(`http://localhost:8787/api/repos/alice/${path}`, { headers: { authorization: 'Bearer alice-token' } });
  return res.ok ? res.json() as any : null;
};
const forgeList = async (path: string, key: string) => {
  const out: any[] = [];
  for (let page = 1; ; page++) {
    const data = await forgeApi(`${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`);
    out.push(...data[key]);
    if (!data.hasMore) return out;
  }
};
const gh = async (path: string) => (await realFetch(`https://api.github.com${path}`, { headers: { authorization: `Bearer ${TOKEN}`, accept: 'application/vnd.github+json' } })).json() as any;
const ghAllPages = async (path: string) => {
  const out: any[] = [];
  for (let page = 1; ; page++) {
    const items = await gh(`${path}${path.includes('?') ? '&' : '?'}per_page=100&page=${page}`);
    out.push(...items);
    if (items.length < 100) return out;
  }
};
const drain = async (match: (body: any) => boolean) => {
  for (let i; (i = queue.findIndex((m) => match(m.body))) >= 0; ) await run(env, queue.splice(i, 1)[0].body, TOKEN);
};
const forgeClone = (name: string) => `http://x:alice-token@localhost:8787/alice/${name}.git`;

try {
  // Git: private mirror, marked as such, every branch, tag and pull request head; nothing pushed when unchanged.
  const R = 'Betree/magicblue';
  const name = forgeName(R);
  await run(env, { inst: 0, repo: R, kind: 'git' }, TOKEN);
  const pushes = calls.filter((c) => c.includes('git-receive-pack') && c.startsWith('POST')).length;
  await run(env, { inst: 0, repo: R, kind: 'git' }, TOKEN);
  assert.equal(calls.filter((c) => c.includes('git-receive-pack') && c.startsWith('POST')).length, pushes, 'unchanged refs push nothing');
  const mirror = (await forgeApi(name)).repository;
  assert.equal(mirror.visibility, 'private');
  assert.equal(mirror.mirror_of, `https://github.com/${R}`);
  const mirrorClone = join(tmp, 'forge-mirror');
  git('clone', '-q', '--mirror', forgeClone(name), mirrorClone);
  git('-C', mirrorClone, 'fsck', '--full');
  assert.deepEqual(localRefs(mirrorClone), githubRefs(R), 'forge mirror has every branch, tag and pull request head');
  git('-C', mirrorClone, 'push', '-q', forgeClone(name), 'HEAD:refs/heads/backup-obsolete');
  await run(env, { inst: 0, repo: R, kind: 'git' }, TOKEN);
  assert.equal(git('ls-remote', forgeClone(name), 'refs/heads/backup-obsolete').trim(), '', 'mirror removes branches absent from source');
  console.log('ok forge git');

  // Issues and pull requests: every number, in budget-sized steps that continue themselves.
  await run(env, { inst: 0, repo: R, kind: 'threads' }, TOKEN);
  assert.ok(queue.some((m) => m.body.kind === 'threads'), 'a full budget queues a continuation');
  await drain((b) => b.kind === 'threads' && b.repo === R);
  const ghThreads = await ghAllPages(`/repos/${R}/issues?state=all`);
  const issues = await forgeList(`${name}/issues?state=all`, 'items');
  const pulls = await forgeList(`${name}/pulls?state=all`, 'items');
  assert.deepEqual([...issues, ...pulls].map((t) => t.number).sort((a, b) => a - b), ghThreads.map((t) => t.number).sort((a, b) => a - b));
  for (const t of ghThreads) {
    const mirrored = [...issues, ...pulls].find((m) => m.number === t.number);
    assert.equal(mirrored.title, t.title);
    assert.equal(mirrored.author_name, t.user.login);
    assert.equal(mirrored.created_at, t.created_at.replace('T', ' ').replace('Z', ''));
    assert.ok([...store.keys()].some((k) => k.startsWith(`data/${R}/threads/${t.number}/`)), `raw JSON for #${t.number} in R2`);
  }
  // The pull request with the most review comments: conversation, line comments and reviews all there.
  const reviewComments = await ghAllPages(`/repos/${R}/pulls/comments`);
  const counts = new Map<number, number>();
  for (const c of reviewComments) { const n = Number(c.pull_request_url.split('/').pop()); counts.set(n, (counts.get(n) ?? 0) + 1); }
  const [busiest] = [...counts].sort((a, b) => b[1] - a[1])[0] ?? [];
  if (busiest) {
    const detail = await forgeApi(`${name}/pulls/${busiest}`);
    const ghConversation = await ghAllPages(`/repos/${R}/issues/${busiest}/comments`);
    const ghReviews = (await ghAllPages(`/repos/${R}/pulls/${busiest}/reviews`)).filter((r) => r.state !== 'PENDING');
    assert.equal(detail.comments.filter((c: any) => c.path).length, counts.get(busiest));
    assert.equal(detail.comments.filter((c: any) => !c.path).length, ghConversation.length);
    assert.equal(detail.reviews.length, ghReviews.length);
    const replies = reviewComments.filter((c) => c.in_reply_to_id && Number(c.pull_request_url.split('/').pop()) === busiest).length;
    assert.equal(detail.comments.filter((c: any) => c.in_reply_to).length, replies, 'review replies point at their comment');
    console.log(`ok PR #${busiest}: ${counts.get(busiest)} line comments, ${ghReviews.length} reviews`);
  }
  const merged = pulls.find((p) => p.state === 'merged');
  assert.ok(merged, 'merged pull requests stay merged');
  assert.ok((await forgeApi(`${name}/pulls/${merged.number}/files`)).files.length > 0, 'merged pull requests have their diff');
  await run(env, { inst: 0, repo: R, kind: 'threads' }, TOKEN);
  assert.ok(!queue.length, 'nothing new: no continuation');
  console.log(`ok forge threads: ${issues.length} issues, ${pulls.length} pull requests`);

  // Wiki: git mirror plus forge wiki pages.
  await run(env, { inst: 0, repo: R, kind: 'wiki' }, TOKEN);
  const wikiClone = join(tmp, 'wiki');
  git('clone', '-q', `https://github.com/${R}.wiki.git`, wikiClone);
  const pageFiles = git('-C', wikiClone, 'ls-files').split('\n').filter((f) => /\.(md|markdown|mediawiki|textile|rdoc|org|creole|asciidoc|pod|rst)$/i.test(f));
  assert.ok(store.has(`state/${R}.wiki.json`), 'wiki bundle in R2');
  assert.equal((await forgeApi(`${name}/wiki`)).pages.length, pageFiles.length);
  assert.ok(await forgeApi(forgeName(`${R}.wiki`)), 'wiki git mirrored to the forge');
  console.log(`ok forge wiki: ${pageFiles.length} pages`);

  // Repository metadata: raw JSON in R2, description on the forge.
  await run(env, { inst: 0, repo: R, kind: 'meta' }, TOKEN);
  const info = JSON.parse(dec.decode(store.get(`data/${R}/meta/repository.json`)));
  assert.ok(store.has(`data/${R}/meta/labels.json`) && store.has(`data/${R}/meta/contributors.json`));
  assert.equal((await forgeApi(name)).repository.description, (info.description ?? '').slice(0, 350));
  const metaSteps = json(`coverage/repos/${R}/meta.json`).steps;
  assert.deepEqual(Object.entries(metaSteps).filter(([, v]: any) => v.error), [], 'every metadata endpoint stored or explained');
  console.log(`ok forge meta: ${Object.values(metaSteps).filter((v: any) => 'ok' in v).length} stored, ${Object.values(metaSteps).filter((v: any) => v.unavailable).length} unavailable to this token`);

  // Discussions, with every comment and reply.
  const D = 'unjs/defu';
  await run(env, { inst: 0, repo: D, kind: 'discussions' }, TOKEN);
  const ghDiscussions = (await (await realFetch('https://api.github.com/graphql', {
    method: 'POST',
    headers: { authorization: `Bearer ${TOKEN}` },
    body: JSON.stringify({ query: 'query { repository(owner: "unjs", name: "defu") { discussions(first: 50) { nodes { number comments(first: 100) { totalCount nodes { replies { totalCount } } } } } } }' }),
  })).json() as any).data.repository.discussions.nodes;
  const forgeDiscussions = await forgeList(`${forgeName(D)}/discussions?state=all`, 'items');
  assert.equal(forgeDiscussions.length, ghDiscussions.length);
  for (const d of ghDiscussions) {
    const expected = d.comments.totalCount + d.comments.nodes.reduce((n: number, c: any) => n + c.replies.totalCount, 0);
    assert.equal((await forgeApi(`${forgeName(D)}/discussions/${d.number}`)).comments.length, expected, `discussion #${d.number} comments and replies`);
  }
  console.log(`ok forge discussions: ${ghDiscussions.length}`);

  // Releases with their files: in R2, and on the forge byte for byte.
  const F = 'sindresorhus/macos-trash';
  await run(env, { inst: 0, repo: F, kind: 'releases' }, TOKEN);
  const ghReleases = await ghAllPages(`/repos/${F}/releases`);
  const forgeReleases = await forgeList(`${forgeName(F)}/releases`, 'releases');
  assert.equal(forgeReleases.length, ghReleases.length);
  for (const r of ghReleases) {
    for (const a of r.assets) {
      assert.equal(store.get(`data/${F}/assets/${a.id}/${a.name}`)?.length, a.size, `${a.name} in R2`);
      const release = forgeReleases.find((m) => m.tag === r.tag_name);
      const res = await realFetch(`http://localhost:8787/api/repos/alice/${forgeName(F)}/releases/${release.id}/assets/${encodeURIComponent(a.name)}`, { headers: { authorization: 'Bearer alice-token' } });
      assert.deepEqual(new Uint8Array(await res.arrayBuffer()), store.get(`data/${F}/assets/${a.id}/${a.name}`), `${a.name} on the forge`);
    }
  }
  const releaseCalls = calls.length;
  await run(env, { inst: 0, repo: F, kind: 'releases' }, TOKEN);
  assert.equal(calls.length - releaseCalls, 1, 'unchanged releases: one list call, nothing re-downloaded or re-imported');
  console.log(`ok forge releases: ${ghReleases.length} with ${ghReleases.flatMap((r) => r.assets).length} files`);

  // LFS: the source is a local repository (git upload-pack), its LFS server faked; the forge's is real.
  // Pointers only in history, under nested paths, on a tag, plus one object GitHub no longer has.
  const L = 'fake/lfs';
  const src = mkdtempSync(join(tmpdir(), 'ghb-lfs-'));
  git('init', '-q', '-b', 'main', src);
  const objects = ['model weights\n'.repeat(1000), 'dataset\n'.repeat(500), 'tagged only\n'.repeat(200)].map((c) => ({ content: enc.encode(c), ...lfsPointer(enc.encode(c)) }));
  const gone = lfsPointer(enc.encode('lost object'));
  commit(src, { 'models/v1/weights.bin': objects[0].text, 'README.md': '# lfs\n' });
  commit(src, { 'data/deep/set.bin': objects[1].text, 'lost.bin': gone.text });
  commit(src, { 'models/v1/weights.bin': null, 'lost.bin': null }, 'drop files');
  git('-C', src, 'checkout', '-q', '-b', 'side');
  commit(src, { 'tagged.bin': objects[2].text });
  git('-C', src, 'tag', 'v1');
  git('-C', src, 'checkout', '-q', 'main');
  git('-C', src, 'branch', '-D', 'side');
  const lfsRequests: string[][] = [];
  fakes.set(`https://github.com/${L}.git/info/lfs/objects/batch`, async (req) => {
    const body = await req.json() as any;
    lfsRequests.push(body.objects.map((o: any) => o.oid));
    return Response.json({ objects: body.objects.map((o: any) => o.oid === gone.oid
      ? { oid: o.oid, size: o.size, error: { code: 404, message: 'Object does not exist' } }
      : { oid: o.oid, size: o.size, actions: { download: { href: `https://lfs.example/${o.oid}`, header: { authorization: 'x' } } } }) });
  });
  fakes.set('https://lfs.example/', (req) => new Response(objects.find((o) => req.url.endsWith(o.oid))!.content));
  serveGit(`https://github.com/${L}.git`, src);
  await run(env, { inst: 0, repo: L, kind: 'git' }, TOKEN);
  await run(env, { inst: 0, repo: L, kind: 'lfs' }, TOKEN);
  for (const o of objects) assert.deepEqual(store.get(`lfs/${o.oid}`), o.content, 'LFS object from history in R2');
  const lfsCoverage = json(`coverage/repos/${L}/lfs.json`);
  assert.equal(lfsCoverage.pointers, 4);
  assert.match(lfsCoverage.missingAtGitHub[gone.oid], /404/, 'objects GitHub lacks are reported, not retried forever');
  assert.equal(lfsCoverage.pendingDownloads, 0);
  const batchFor = async (o: { oid: string; size: number }) => (await (await realFetch(`http://localhost:8787/alice/${forgeName(L)}.git/info/lfs/objects/batch`, {
    method: 'POST',
    headers: { authorization: 'Basic ' + btoa('x:alice-token'), accept: 'application/vnd.git-lfs+json', 'content-type': 'application/vnd.git-lfs+json' },
    body: JSON.stringify({ operation: 'download', objects: [{ oid: o.oid, size: o.size }] }),
  })).json() as any).objects[0].actions.download;
  for (const o of objects) {
    const dl = await batchFor(o);
    assert.deepEqual(new Uint8Array(await (await realFetch(dl.href, { headers: dl.header })).arrayBuffer()), o.content, 'LFS object on the forge');
  }
  // Nothing new: no rescan of history, no downloads.
  lfsRequests.length = 0;
  await run(env, { inst: 0, repo: L, kind: 'lfs' }, TOKEN);
  assert.equal(lfsRequests.length, 0);
  console.log('ok forge LFS: history, nested paths, tags');

  // The source renames its default branch and deletes the old one: the mirror follows.
  git('-C', src, 'branch', '-m', 'main', 'trunk');
  git('-C', src, 'symbolic-ref', 'HEAD', 'refs/heads/trunk');
  await run(env, { inst: 0, repo: L, kind: 'git' }, TOKEN);
  assert.equal((await forgeApi(forgeName(L))).repository.default_branch, 'trunk');
  // Artifacts can't move a repository's HEAD, so the branch the mirror was created with can't be deleted: kept as it was.
  assert.ok(git('ls-remote', forgeClone(forgeName(L)), 'refs/heads/trunk').trim(), 'new default branch mirrored');
  assert.ok(git('ls-remote', forgeClone(forgeName(L)), 'refs/tags/v1').trim(), 'tags kept');
  console.log('ok forge default branch rename');

  // Renamed at the source (same repository id): the mirror is renamed and keeps everything.
  fakes.set('https://api.github.com/installation/repositories', () => Response.json({ repositories: [{ id: 99, full_name: L, owner: { login: 'fake', type: 'User' } }] }));
  await run(env, { inst: 7 }, TOKEN);
  const L2 = 'fake/lfs-renamed';
  fakes.set('https://api.github.com/installation/repositories', () => Response.json({ repositories: [{ id: 99, full_name: L2, owner: { login: 'fake', type: 'User' } }] }));
  await run(env, { inst: 7 }, TOKEN);
  queue.length = 0;
  const renamedMirror = (await forgeApi(forgeName(L2))).repository;
  assert.equal(renamedMirror.mirror_of, `https://github.com/${L2}`);
  assert.equal(renamedMirror.visibility, 'private');
  serveGit(`https://github.com/${L2}.git`, src);
  await run(env, { inst: 0, repo: L2, kind: 'git' }, TOKEN);
  assert.ok(git('ls-remote', forgeClone(forgeName(L2)), 'refs/heads/trunk').trim(), 'renamed mirror still syncs');
  rmSync(src, { recursive: true, force: true });
  console.log('ok forge rename');

  // A repository of the mirror's name that this backup didn't create is never taken over.
  await realFetch('http://localhost:8787/api/repos', { method: 'POST', headers: { authorization: 'Bearer alice-token', 'content-type': 'application/json' }, body: JSON.stringify({ name: 'fake.taken', visibility: 'public' }) });
  const { forge } = await import('./src/forge.ts');
  await assert.rejects(forge(env).ensure('fake.taken', 'https://github.com/fake/taken'), /refusing to take it over/);
  assert.equal((await forgeApi('fake.taken')).repository.mirror_of, null);
  fakes.clear();
  console.log('ok forge takeover guard');

  // The account (linked user token): profile, stars, gists as git mirrors.
  await bucket.put(USER_TOKEN_KEY, JSON.stringify({ access_token: TOKEN, expires_at: null }));
  await run(env, { account: true });
  const user = JSON.parse(dec.decode(store.get('account/user.json')));
  assert.ok(user.login, 'profile');
  assert.ok(store.has('account/starred.json') && store.has('account/following.json'));
  const gists = await ghAllPages('/gists');
  for (const g of gists) assert.ok(await forgeApi(`gist.${g.id}`), `gist ${g.id} mirrored`);
  const accountSteps = json('coverage/account.json').steps;
  assert.deepEqual(Object.entries(accountSteps).filter(([, v]: any) => v.error), [], 'every account endpoint stored or explained');
  console.log(`ok account ${user.login}: ${gists.length} gists; projects ${JSON.stringify(accountSteps.projects)}`);
  console.log('all ok');
} catch (e) {
  writeFileSync(join(tmpdir(), 'ghb-forge-dev.log'), devLog);
  console.error(`forge log: ${join(tmpdir(), 'ghb-forge-dev.log')}`);
  throw e;
} finally {
  children.forEach((c) => c.kill());
  rmSync(tmp, { recursive: true, force: true });
  rmSync(forgeState, { recursive: true, force: true });
}
