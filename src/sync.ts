// What gets backed up, per job kind. Everything lands in R2 as raw GitHub JSON (lossless); the forge
// gets the parts it can show (git, issues, pull requests, reviews, discussions, releases, wiki, LFS).
//
// R2 layout:
//   repos/<key>/<time>.bundle              git snapshots (<key>: owner/repo, owner/repo.wiki, gists/<id>); .empty markers
//   lfs/<oid>                              Git LFS objects (any commit of any ref)
//   data/<repo>/threads/<n>/<updated>.json issue or pull request with comments, timeline, reviews; one per version
//   data/<repo>/discussions/<n>/<updated>.json
//   data/<repo>/releases.json              all releases (every version in history/)
//   data/<repo>/assets/<asset id>/<name>   release files
//   data/<repo>/attachments/<id>           files and images pasted into bodies and comments
//   data/<repo>/actions/...                workflow runs, jobs, logs, artifacts (actions.ts)
//   data/<repo>/checks/<sha>.json          check suites, check runs, annotations, statuses per commit (checks.ts)
//   data/<repo>/meta/...                   settings, labels, milestones, collaborators, hooks, rulesets... (meta.ts)
//   account/..., orgs/<org>/...            account- and org-level data (meta.ts)
//   history/<key>/<sha256>.json            every distinct version of every JSON file above
//   coverage/...                           per collector: stored, unavailable (and why), failed
//   state/..., cache/...                   sync cursors, ETags

import { syncActions } from './actions.ts';
import { storageEnv } from './artifact-store.ts';
import { syncChecks } from './checks.ts';
import { forge, forgeName } from './forge.ts';
import { backupGit, fetchPack, hex, putStream, remote } from './git.ts';
import { gh, ghAll, graphql, installationToken, orNull } from './github.ts';
import type { Env, Job } from './index.ts';
import { syncAccount, syncMeta, syncOrg } from './meta.ts';
import { POINTER_MAX, scanPack } from './pack.ts';
import { download, putCoverage, putJson, putState, saveAttachments, stateOf, TIME_BUDGET } from './store.ts';

/** Threads synced per queue message; more continue in a follow-up message. */
const THREAD_BUDGET = 25;
const WEEK = 7 * 24 * 3600e3;
/** body_html: rendered Markdown, whose signed image URLs make attachments of private repos downloadable. */
const FULL = 'application/vnd.github.full+json';

export const KINDS = ['git', 'lfs', 'threads', 'discussions', 'releases', 'wiki', 'meta', 'actions', 'checks'] as const;

/** token: tests pass a plain GitHub token instead of the App's installation token. */
export async function run(env: Env, job: Job, testToken?: string) {
  env = storageEnv(env);
  if ('migrateArtifacts' in job || 'cleanupLegacyArtifacts' in job) return;
  if ('audit' in job) return;
  if ('account' in job) return syncAccount(env, job);
  const token = testToken ?? await installationToken(env, job.inst);
  if ('org' in job) return syncOrg(env, job, token);
  if (!('repo' in job)) return sweep(env, job.inst, token);
  const { repo, kind } = job;
  if (kind === 'git') return syncGit(env, repo, token);
  if (kind === 'lfs') return syncLfs(env, job, repo, token);
  if (kind === 'threads') return syncThreads(env, job, repo, token, job.number);
  if (kind === 'discussions') return syncDiscussions(env, job, repo, token);
  if (kind === 'releases') return syncReleases(env, repo, token);
  if (kind === 'wiki') return syncWiki(env, repo, token);
  if (kind === 'meta') return syncMeta(env, job, repo, token);
  if (kind === 'actions') return syncActions(env, job, repo, token, job.number);
  if (kind === 'checks') return syncChecks(env, job, repo, token, job.sha, job.at);
}

async function sweep(env: Env, inst: number, token: string) {
  const repos: any[] = await ghAll(token, '/installation/repositories', { key: 'repositories' });
  // Renames and transfers keep the repository id. New names start a fresh backup path (the old one stays,
  // with a pointer to the new name); the forge mirror is renamed so its history continues.
  for (const r of repos) {
    const known = await stateOf(env, `repo-ids/${r.id}`);
    if (known?.full_name === r.full_name) continue;
    if (known) await renamed(env, known.full_name, r.full_name);
    await putState(env, `repo-ids/${r.id}`, { full_name: r.full_name });
  }
  await putState(env, `installations/${inst}`, { account: repos[0]?.owner?.login, repos: repos.map((r) => r.full_name) });
  const jobs: Job[] = repos.flatMap((r) => KINDS.map((kind) => ({ inst, repo: r.full_name as string, kind })));
  const account = repos[0]?.owner;
  if (account?.type === 'Organization') jobs.push({ inst, org: account.login });
  for (let i = 0; i < jobs.length; i += 100) await env.QUEUE.sendBatch(jobs.slice(i, i + 100).map((body) => ({ body })));
}

async function renamed(env: Env, from: string, to: string) {
  console.log(`${from} is now ${to}`);
  const at = new Date().toISOString();
  await putJson(env, `data/${from}/meta/renamed-to.json`, { to, at });
  await putJson(env, `data/${to}/meta/renamed-from.json`, { from, at });
  if (!env.FORGE_TOKEN) return;
  const f = forge(env);
  await f.rename(forgeName(from), forgeName(to), `https://github.com/${from}`, `https://github.com/${to}`);
  await f.rename(forgeName(`${from}.wiki`), forgeName(`${to}.wiki`), `https://github.com/${from}/wiki`, `https://github.com/${to}/wiki`);
}

// ---- git ----

async function syncGit(env: Env, repo: string, token: string) {
  const result = await backupGit(env, repo, `https://github.com/${repo}.git`, `x-access-token:${token}`, { name: forgeName(repo), source: `https://github.com/${repo}` });
  await putCoverage(env, `repos/${repo}/git`, result ? { refs: result.refs.length, changed: result.changed, artifacts: result.artifacts } : { unavailable: 'repository not found or not readable' });
}

// ---- Git LFS: pointers found in any commit of any ref (pack.ts), objects to R2 and the forge ----

async function syncLfs(env: Env, job: Job, repo: string, token: string) {
  const url = `https://github.com/${repo}.git`;
  const auth = `x-access-token:${token}`;
  const adv = await remote(url, auth).refs('git-upload-pack');
  if (!adv) return;
  // scanned: tips whose whole history was scanned. oids: every pointer seen. missing: objects GitHub doesn't have.
  const state = (await stateOf(env, `${repo}/lfs`)) ?? {};
  const scanned: string[] = state.scanned ?? [];
  const oids: Record<string, number> = state.oids ?? {};
  const missing: Record<string, string> = state.missing ?? {};
  const tips = [...new Set(adv.refs.filter(([, ref]) => ref !== 'HEAD').map(([sha]) => sha))];
  const fresh = tips.filter((sha) => !scanned.includes(sha));
  let partial = state.partial ?? false;
  if (fresh.length) {
    // Only objects new since the last scan; small blobs only (pointers are tiny), when GitHub supports filters.
    const result = await scanPack(await fetchPack(remote(url, auth), fresh, scanned, `blob:limit=${POINTER_MAX}`));
    for (const p of result.pointers) oids[p.oid] = p.size;
    partial ||= result.partial;
  }
  const save = () => putState(env, `${repo}/lfs`, { scanned: tips, oids, missing, partial });
  await save();

  const started = Date.now();
  let downloaded = 0;
  const pending: { oid: string; size: number }[] = [];
  for (const [oid, size] of Object.entries(oids)) if (!missing[oid] && !(await env.BUCKET.head(`lfs/${oid}`))) pending.push({ oid, size });
  for (let i = 0; i < pending.length; i += 100) {
    if (Date.now() - started > TIME_BUDGET) {
      await env.QUEUE.send(job);
      break;
    }
    const batch = await lfsBatch(url, 'Basic ' + btoa(auth), 'download', pending.slice(i, i + 100));
    for (const o of batch.objects ?? []) {
      const dl = o.actions?.download;
      // 404/410: GitHub doesn't have the object (never uploaded, or deleted); retrying won't help.
      if (!dl) { missing[o.oid] = `${o.error?.code} ${o.error?.message}`; continue; }
      const res = await fetch(dl.href, { headers: dl.header });
      if (!res.ok || !res.body) throw new Error(`${repo}: LFS download ${o.oid}: ${res.status}`);
      await putStream(env.BUCKET, `lfs/${o.oid}`, res.body);
      downloaded++;
    }
    await save();
  }

  if (env.FORGE_TOKEN) {
    const name = forgeName(repo);
    const have = [];
    for (const [oid, size] of Object.entries(oids)) if (!missing[oid]) have.push({ oid, size });
    for (let i = 0; i < have.length; i += 100) {
      const upload = await forge(env).lfs(name, 'upload', have.slice(i, i + 100));
      for (const o of upload.objects ?? []) {
        const up = o.actions?.upload;
        if (!up) continue; // the forge already has it
        const obj = await env.BUCKET.get(`lfs/${o.oid}`);
        if (!obj) continue; // still downloading
        const res = await fetch(up.href, { method: 'PUT', headers: { ...up.header, 'content-length': String(obj.size) }, body: obj.body });
        if (!res.ok) throw new Error(`${repo}: LFS upload ${o.oid} to forge: ${res.status}`);
        const verify = o.actions?.verify;
        if (verify) await fetch(verify.href, { method: 'POST', headers: { ...verify.header, 'content-type': 'application/vnd.git-lfs+json' }, body: JSON.stringify({ oid: o.oid, size: o.size }) });
      }
    }
  }
  const left = pending.length - downloaded - pending.filter((o) => missing[o.oid]).length;
  await putCoverage(env, `repos/${repo}/lfs`, { pointers: Object.keys(oids).length, missingAtGitHub: missing, partialScan: partial, pendingDownloads: left });
}

export async function lfsBatch(url: string, auth: string, operation: string, objects: { oid: string; size: number }[]) {
  const res = await fetch(`${url}/info/lfs/objects/batch`, {
    method: 'POST',
    headers: { authorization: auth, accept: 'application/vnd.git-lfs+json', 'content-type': 'application/vnd.git-lfs+json', 'user-agent': 'gh-backup' },
    body: JSON.stringify({ operation, transfers: ['basic'], objects }),
  });
  if (!res.ok) throw new Error(`LFS batch ${url}: ${res.status} ${await res.text()}`);
  return res.json<any>();
}

// ---- issues and pull requests ----

async function syncThreads(env: Env, job: Job, repo: string, token: string, number?: number) {
  if (number) {
    const thread = await loadThread(env, token, repo, number);
    if (thread) return saveThreads(env, repo, [thread]);
    // Deleted or transferred at the source: the backup keeps every version; this records that it went.
    return putJson(env, `data/${repo}/threads/${number}/gone.json`, { number, observedAt: new Date().toISOString() });
  }
  const key = `${repo}/threads`;
  const state = (await stateOf(env, key)) ?? {};
  // Weekly, start over: reactions don't change updated_at, and this catches anything the cursors missed.
  if (!state.fullAt || Date.now() - state.fullAt > WEEK) Object.assign(state, { since: undefined, seenAtSince: [], fullAt: Date.now(), commentsSince: new Date(Date.now() - 2000).toISOString() });
  const since: string | undefined = state.since;
  const seen = new Set<number>(state.seenAtSince ?? []);
  const numbers = new Map<number, any>(); // number -> issue/PR list item, when we have one

  // Edited comments don't touch their issue's updated_at: the repository-wide comment lists do.
  const queriedAt = new Date(Date.now() - 2000).toISOString();
  let commentsSince: string = state.commentsSince ?? queriedAt;
  const comments: any[] = [];
  for (const path of ['issues/comments', 'pulls/comments']) {
    const res = await gh(token, `/repos/${repo}/${path}?sort=updated&direction=asc&per_page=100&since=${commentsSince}`);
    if (res.ok) comments.push(...await res.json<any[]>());
    else await res.body?.cancel();
  }
  comments.sort((a, b) => a.updated_at.localeCompare(b.updated_at));
  let commentsDone = comments.length < 100;
  for (const c of comments) {
    if (numbers.size >= THREAD_BUDGET) { commentsDone = false; break; }
    numbers.set(Number((c.issue_url ?? c.pull_request_url).split('/').pop()), undefined);
    commentsSince = c.updated_at;
  }
  if (commentsDone) commentsSince = queriedAt;

  // Issues and pull requests share /issues, oldest change first, so a cursor can resume anywhere.
  const querySince = since ? new Date(Date.parse(since) - 1000).toISOString() : undefined;
  const candidates: any[] = [];
  for (let page = 1; numbers.size + candidates.length <= THREAD_BUDGET; page++) {
    const res = await gh(token, `/repos/${repo}/issues?state=all&sort=updated&direction=asc&per_page=100&page=${page}${querySince ? `&since=${querySince}` : ''}`, { accept: FULL });
    if (res.status === 410) { // issues disabled: pull requests only
      candidates.push(...await changedPulls(token, repo, since, seen));
      break;
    }
    if (!res.ok) throw new Error(`GitHub /repos/${repo}/issues: ${res.status} ${await res.text()}`);
    const items: any[] = await res.json();
    candidates.push(...items.filter((item) => !since || item.updated_at > since || (item.updated_at === since && !seen.has(item.number))));
    if (items.length < 100) break;
  }
  const page = candidates.slice(0, Math.max(0, THREAD_BUDGET - numbers.size));
  for (const item of page) numbers.set(item.number, item.head ? undefined : item);

  const threads = [];
  for (const [n, item] of numbers) threads.push(await loadThread(env, token, repo, n, item));
  const attachments = await saveThreads(env, repo, threads.filter(Boolean));

  const next = { ...state, commentsSince };
  if (page.length) {
    const nextSince = page.at(-1).updated_at;
    const nextSeen = nextSince === since ? seen : new Set<number>();
    for (const item of page) if (item.updated_at === nextSince) nextSeen.add(item.number);
    Object.assign(next, { since: nextSince, seenAtSince: [...nextSeen] });
  }
  await putState(env, key, next);
  const more = candidates.length > page.length || !commentsDone;
  if (more) await env.QUEUE.send(job);
  await putCoverage(env, `repos/${repo}/threads`, { synced: threads.length, upTo: next.since ?? null, more, attachments });
}

// Pull requests updated since `since`, oldest first, at most one budget's worth.
async function changedPulls(token: string, repo: string, since: string | undefined, seen: Set<number>) {
  const out: any[] = [];
  for (let page = 1; ; page++) {
    const res = await gh(token, `/repos/${repo}/pulls?state=all&sort=updated&direction=desc&per_page=100&page=${page}`);
    if (!res.ok) throw new Error(`GitHub /repos/${repo}/pulls: ${res.status} ${await res.text()}`);
    const pulls: any[] = await res.json();
    const newer = pulls.filter((p) => !since || p.updated_at >= since);
    out.push(...newer);
    if (pulls.length < 100 || newer.length < pulls.length) break;
  }
  return out.reverse().filter((p) => p.updated_at !== since || !seen.has(p.number)).slice(0, THREAD_BUDGET + 1);
}

async function loadThread(env: Env, token: string, repo: string, number: number, issue?: any) {
  const all = (path: string, accept = FULL) => orNull(ghAll(token, `/repos/${repo}${path}`, { accept }));
  issue ??= await all(`/issues/${number}`);
  let pull: any = null;
  if (!issue || issue.pull_request) {
    pull = await all(`/pulls/${number}`);
    if (!pull) return null; // deleted or transferred
    issue ??= pull;
  }
  const thread: Record<string, any> = {
    issue,
    comments: (await all(`/issues/${number}/comments`)) ?? [],
    timeline: (await all(`/issues/${number}/timeline`, 'application/vnd.github+json')) ?? [],
    reactions: (await all(`/issues/${number}/reactions`, 'application/vnd.github+json')) ?? [],
  };
  if (issue.sub_issues_summary?.total) thread.subIssues = (await all(`/issues/${number}/sub_issues`, 'application/vnd.github+json')) ?? [];
  if (pull) {
    thread.pull = pull;
    thread.reviews = (await all(`/pulls/${number}/reviews`)) ?? [];
    thread.reviewComments = (await all(`/pulls/${number}/comments`)) ?? [];
    thread.commits = (await all(`/pulls/${number}/commits`, 'application/vnd.github+json')) ?? [];
  }
  return thread;
}

/** Rendered HTML holds short-lived signed URLs: needed to fetch attachments, noise in the backup. */
function withoutHtml(value: any): any {
  if (Array.isArray(value)) return value.map(withoutHtml);
  if (!value || typeof value !== 'object') return value;
  return Object.fromEntries(Object.entries(value).filter(([k]) => !['body_html', 'body_text', 'bodyHTML'].includes(k)).map(([k, v]) => [k, withoutHtml(v)]));
}
/** Every body and rendered body in a payload. */
function bodies(value: any, out: string[] = []): string[] {
  if (Array.isArray(value)) value.forEach((v) => bodies(v, out));
  else if (value && typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) {
      if (typeof v === 'string' && ['body', 'body_html', 'bodyHTML'].includes(k)) out.push(v);
      else if (typeof v === 'object') bodies(v, out);
    }
  }
  return out;
}

async function saveThreads(env: Env, repo: string, threads: any[]) {
  const attachments = { stored: 0, failed: [] as string[] };
  for (const t of threads) {
    const got = await saveAttachments(env, `data/${repo}`, bodies(t));
    attachments.stored += got.stored;
    attachments.failed.push(...got.failed);
    await putJson(env, `data/${repo}/threads/${t.issue.number}/${t.issue.updated_at}.json`, withoutHtml(t));
  }
  await importToForge(env, repo, threads.map((t) => forgeThread(repo, t)));
  return attachments;
}

const login = (user: any) => user?.login ?? 'ghost';
const byCreated = (a: any, b: any) => a.createdAt.localeCompare(b.createdAt);

export function forgeThread(repo: string, { issue, comments, pull, reviews, reviewComments }: any) {
  const thread = {
    number: issue.number,
    title: issue.title,
    body: issue.body ?? '',
    author: login(issue.user),
    createdAt: issue.created_at,
    updatedAt: issue.updated_at,
    closedAt: issue.closed_at,
  };
  const conversation = comments.map((c: any) => ({ id: `ic${c.id}`, author: login(c.user), body: c.body ?? '', createdAt: c.created_at, updatedAt: c.updated_at }));
  if (!pull) return { kind: 'issue', state: issue.state, ...thread, comments: conversation };
  return {
    kind: 'pull',
    ...thread,
    state: pull.merged_at ? 'merged' : pull.state,
    base: pull.base.ref,
    // Heads from forks keep GitHub's owner:branch label, so they never match a branch of the mirror.
    head: pull.head.repo?.full_name === repo ? pull.head.ref : pull.head.label,
    baseSha: pull.base.sha,
    headSha: pull.head.sha,
    mergedSha: pull.merged_at ? pull.merge_commit_sha : null,
    mergedAt: pull.merged_at,
    mergedBy: pull.merged_by?.login ?? null,
    draft: !!pull.draft,
    reviews: reviews
      .filter((r: any) => r.state !== 'PENDING' && r.submitted_at)
      .map((r: any) => ({ id: `rv${r.id}`, author: login(r.user), state: r.state.toLowerCase(), body: r.body ?? '', commitSha: r.commit_id, createdAt: r.submitted_at })),
    comments: [
      ...conversation,
      ...reviewComments.map((c: any) => ({
        id: `rc${c.id}`,
        author: login(c.user),
        body: c.body ?? '',
        createdAt: c.created_at,
        updatedAt: c.updated_at,
        path: c.path,
        // Outdated comments have no current line; they keep the line they were written on.
        line: c.line ?? c.original_line,
        side: c.side === 'LEFT' ? 'old' : 'new',
        commitSha: c.line != null ? c.commit_id : c.original_commit_id,
        reviewId: c.pull_request_review_id ? `rv${c.pull_request_review_id}` : null,
        inReplyTo: c.in_reply_to_id ? `rc${c.in_reply_to_id}` : null,
      })),
    ].sort(byCreated),
  };
}

/** POST /mirror in requests of at most 50 threads and ~4 MB. */
async function importToForge(env: Env, repo: string, threads: object[]) {
  if (!env.FORGE_TOKEN || !threads.length) return;
  const f = forge(env);
  const name = forgeName(repo);
  await f.ensure(name, `https://github.com/${repo}`);
  let batch: object[] = [];
  let size = 0;
  for (const t of threads) {
    const bytes = JSON.stringify(t).length;
    if (batch.length && (batch.length === 50 || size + bytes > 4e6)) {
      await f.import(name, { threads: batch });
      batch = [];
      size = 0;
    }
    batch.push(t);
    size += bytes;
  }
  await f.import(name, { threads: batch });
}

// ---- discussions (GraphQL only) ----

const REACTIONS = 'reactionGroups { content reactors { totalCount } }';
const COMMENT = `id databaseId body bodyHTML createdAt updatedAt lastEditedAt isAnswer isMinimized minimizedReason upvoteCount author { login } ${REACTIONS}`;
const PAGE = 'pageInfo { hasNextPage endCursor }';
const DISCUSSIONS = `query($owner: String!, $name: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    hasDiscussionsEnabled
    discussionCategories(first: 100) { nodes { id name slug emoji description isAnswerable } }
    discussions(first: 20, after: $after, orderBy: { field: UPDATED_AT, direction: DESC }) {
      ${PAGE}
      nodes {
        id number title body bodyHTML createdAt updatedAt lastEditedAt closed closedAt stateReason locked upvoteCount url
        author { login } category { name slug } answer { id } answerChosenAt answerChosenBy { login }
        labels(first: 100) { nodes { name } } ${REACTIONS}
        poll { question totalVoteCount options(first: 100) { nodes { option totalVoteCount } } }
        comments(first: 50) { ${PAGE} nodes { ${COMMENT} replies(first: 50) { ${PAGE} nodes { ${COMMENT} } } } }
      }
    }
  }
}`;
const MORE_COMMENTS = `query($id: ID!, $after: String) { node(id: $id) { ... on Discussion {
  comments(first: 50, after: $after) { ${PAGE} nodes { ${COMMENT} replies(first: 50) { ${PAGE} nodes { ${COMMENT} } } } } } } }`;
const MORE_REPLIES = `query($id: ID!, $after: String) { node(id: $id) { ... on DiscussionComment {
  replies(first: 50, after: $after) { ${PAGE} nodes { ${COMMENT} } } } } }`;

// Newest first until we reach what the last pass saw; a pass spans as many messages as it needs (the
// GraphQL cursor is saved), and starts over from the top weekly to pick up edits that keep updatedAt.
async function syncDiscussions(env: Env, job: Job, repo: string, token: string) {
  const [owner, name] = repo.split('/');
  const key = `${repo}/discussions`;
  const state = (await stateOf(env, key)) ?? {};
  if (!state.pass && (!state.fullAt || Date.now() - state.fullAt > WEEK)) Object.assign(state, { since: undefined, fullAt: Date.now() });
  const since: string | undefined = state.since;
  const pass = state.pass ?? { after: null, top: since ?? '' };
  const started = Date.now();
  const attachments = { stored: 0, failed: [] as string[] };
  let synced = 0;
  for (;;) {
    const data = await graphql(token, DISCUSSIONS, { owner, name, after: pass.after });
    if (!data.repository?.hasDiscussionsEnabled) return putCoverage(env, `repos/${repo}/discussions`, { unavailable: 'discussions are turned off' });
    if (!pass.after) await putJson(env, `data/${repo}/discussions/categories.json`, data.repository.discussionCategories.nodes);
    const conn = data.repository.discussions;
    const newer = conn.nodes.filter((d: any) => !since || d.updatedAt >= since);
    for (const d of newer) {
      d.comments.nodes = await rest(token, MORE_COMMENTS, d.id, d.comments, (n) => n.comments);
      for (const c of d.comments.nodes) c.replies.nodes = await rest(token, MORE_REPLIES, c.id, c.replies, (n) => n.replies);
      const got = await saveAttachments(env, `data/${repo}`, bodies(d));
      attachments.stored += got.stored;
      attachments.failed.push(...got.failed);
      await putJson(env, `data/${repo}/discussions/${d.number}/${d.updatedAt}.json`, withoutHtml(d));
      if (d.updatedAt > pass.top) pass.top = d.updatedAt;
    }
    await importToForge(env, repo, newer.map(forgeDiscussion));
    synced += newer.length;
    if (!conn.pageInfo.hasNextPage || newer.length < conn.nodes.length) break;
    pass.after = conn.pageInfo.endCursor;
    if (Date.now() - started > TIME_BUDGET) {
      await putState(env, key, { ...state, pass });
      await env.QUEUE.send(job);
      return putCoverage(env, `repos/${repo}/discussions`, { synced, more: true, attachments });
    }
  }
  await putState(env, key, { since: pass.top || since, fullAt: state.fullAt });
  await putCoverage(env, `repos/${repo}/discussions`, { synced, more: false, attachments });
}

/** All nodes of a GraphQL connection whose first page we already have. */
export async function rest(token: string, query: string, id: string, first: any, pick: (node: any) => any) {
  const nodes = [...first.nodes];
  for (let page = first.pageInfo; page.hasNextPage; ) {
    const conn = pick((await graphql(token, query, { id, after: page.endCursor })).node);
    nodes.push(...conn.nodes);
    page = conn.pageInfo;
  }
  return nodes;
}

const FORGE_CATEGORIES = ['general', 'ideas', 'q-a', 'show-and-tell', 'announcements'];
export function forgeDiscussion(d: any) {
  const comment = (c: any) => ({ id: c.id, author: login(c.author), body: c.body, createdAt: c.createdAt, updatedAt: c.updatedAt });
  return {
    kind: 'discussion',
    number: d.number,
    title: d.title,
    body: d.body,
    author: login(d.author),
    state: d.closed ? 'closed' : 'open',
    category: FORGE_CATEGORIES.includes(d.category?.slug) ? d.category.slug : 'general',
    createdAt: d.createdAt,
    updatedAt: d.updatedAt,
    closedAt: d.closedAt,
    // The forge's discussion comments are flat: replies follow the comment they answer.
    comments: d.comments.nodes.flatMap((c: any) => [comment(c), ...c.replies.nodes.map(comment)]),
  };
}

// ---- releases and their files ----

async function syncReleases(env: Env, repo: string, token: string) {
  const releases: any[] | null = await orNull(ghAll(token, `/repos/${repo}/releases`, { cache: env.BUCKET }));
  if (!releases) return putCoverage(env, `repos/${repo}/releases`, { unavailable: 'repository not found or not readable' });
  await putJson(env, `data/${repo}/releases.json`, releases);
  // Download counts change all the time; they're kept (above), but don't make the rest run again.
  const hash = hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify(releases, (k, v) => (k === 'download_count' ? undefined : v)))));
  if ((await stateOf(env, `${repo}/releases`))?.hash === hash) return;

  // Files are downloaded once (by asset id), so an interrupted job resumes where it stopped.
  const files: Record<string, string> = {};
  for (const r of releases) {
    for (const a of r.assets) files[`${r.tag_name}/${a.name}`] = await download(env, token, `/repos/${repo}/releases/assets/${a.id}`, `data/${repo}/assets/${a.id}/${a.name}`, a.content_type);
  }
  const rendered = await orNull(ghAll(token, `/repos/${repo}/releases`, { accept: FULL }));
  const attachments = await saveAttachments(env, `data/${repo}`, bodies(rendered ?? releases));

  if (env.FORGE_TOKEN) {
    const f = forge(env);
    const name = forgeName(repo);
    await f.ensure(name, `https://github.com/${repo}`);
    const { releases: mirrored } = await f.import(name, {
      releases: releases.map((r) => ({
        tag: r.tag_name,
        name: r.name ?? '',
        body: r.body ?? '',
        draft: r.draft,
        prerelease: r.prerelease,
        author: login(r.author),
        createdAt: r.created_at,
        publishedAt: r.published_at,
      })),
    });
    for (const r of releases) {
      const target = mirrored.find((m: any) => m.tag === r.tag_name);
      if (!target) continue;
      for (const a of r.assets) {
        if (target.assets.some((m: any) => m.name === a.name && m.size === a.size)) continue;
        // ponytail: the forge holds files up to 100 MiB with plain names; bigger or odd ones stay R2-only
        if (a.size > 100 * 1024 * 1024 || !/^[A-Za-z0-9._+-][A-Za-z0-9._+ -]{0,199}$/.test(a.name)) continue;
        const obj = await env.BUCKET.get(`data/${repo}/assets/${a.id}/${a.name}`);
        if (obj) await f.putAsset(name, target.id, a.name, obj.body, obj.size, a.content_type || 'application/octet-stream');
      }
      for (const m of target.assets) if (!r.assets.some((a: any) => a.name === m.name)) await f.deleteAsset(name, target.id, m.name);
    }
  }
  await putState(env, `${repo}/releases`, { hash });
  await putCoverage(env, `repos/${repo}/releases`, { releases: releases.length, files, attachments });
}

// ---- wiki: a git repository on GitHub; pages in the forge ----

const WIKI_PAGE = /\.(md|markdown|mdown|mkdn|mkd|mediawiki|wiki|textile|rdoc|org|creole|asciidoc|adoc|asc|pod|rst)$/i;

async function syncWiki(env: Env, repo: string, token: string) {
  const wiki = forgeName(`${repo}.wiki`);
  const result = await backupGit(env, `${repo}.wiki`, `https://github.com/${repo}.wiki.git`, `x-access-token:${token}`, { name: wiki, source: `https://github.com/${repo}/wiki` }, true);
  await putCoverage(env, `repos/${repo}/wiki`, result ? { refs: result.refs.length, changed: result.changed } : { unavailable: 'no wiki (never created, or turned off)' });
  if (!result?.refs.length || !env.FORGE_TOKEN) return;
  if ((await stateOf(env, `${repo}/wiki-pages`))?.hash === result.hash) return;

  const f = forge(env);
  const pages = [];
  for (const dirs = ['']; dirs.length; ) {
    const tree = await f.get(`/${wiki}/tree?path=${encodeURIComponent(dirs.pop()!)}`);
    for (const e of tree.entries) {
      if (e.type === 'tree') dirs.push(e.path);
      else if (WIKI_PAGE.test(e.name)) {
        pages.push({
          title: e.name.replace(WIKI_PAGE, '').replace(/-/g, ' '),
          content: await f.raw(`/${wiki}/raw?path=${encodeURIComponent(e.path)}`),
          author: tree.commit.author.name,
          updatedAt: tree.commit.author.date,
        });
      }
    }
  }
  const name = forgeName(repo);
  await f.ensure(name, `https://github.com/${repo}`);
  await f.import(name, { wiki: pages });
  await putState(env, `${repo}/wiki-pages`, { hash: result.hash });
}
