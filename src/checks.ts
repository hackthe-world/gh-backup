// CI results per commit: check suites, check runs (every attempt, with annotations) and commit statuses,
// for every commit reachable from any ref (branches, tags, pull request heads).
//   data/<repo>/checks/<sha>.json     { sha, suites, runs, annotations, statuses } (every version in history/)
// Commits are found by walking the commit graph over GraphQL, 100 commits per request, each with whether
// it has any checks or statuses at all, so commits without CI cost no REST requests. The walk, the REST
// queue and the rechecks are budgeted (time, and a share of the hourly REST quota kept for everything
// else) and resume where they stopped. Unfinished results are rechecked until they finish (hourly for a
// day, daily for a month, weekly after that); check_suite/check_run/status webhooks refresh single commits.

import { ghAll, graphql, quotaLeft, Unavailable } from './github.ts';
import { remote } from './git.ts';
import type { Env, Job } from './index.ts';
import { putCoverage, putJson, putState, stateOf, TIME_BUDGET } from './store.ts';

const HOUR = 3600e3, DAY = 24 * HOUR;
/** REST quota share the backfill leaves for webhooks and the other collectors. */
const RESERVE = 0.3;
const ROLLUP = 'checkSuites(first: 0) { totalCount } statusCheckRollup { state }';
const HISTORY = `query($owner: String!, $name: String!, $oid: GitObjectID!) { repository(owner: $owner, name: $name) { object(oid: $oid) {
  ... on Tag { target { oid } }
  ... on Commit { history(first: 100) { nodes { oid committedDate parents(first: 100) { nodes { oid } } ${ROLLUP} } } } } } }`;

type Rollup = { checkSuites?: { totalCount: number }; statusCheckRollup?: { state: string } | null };
const hasAny = (c: Rollup) => !!c.statusCheckRollup || !!c.checkSuites?.totalCount;
const finished = (c: Rollup) => !['PENDING', 'EXPECTED'].includes(c.statusCheckRollup?.state ?? '');
/** When an unfinished commit is looked at next. */
const nextCheck = (since: number, now: number) => now + (now - since < DAY ? 0 : now - since < 30 * DAY ? DAY : 7 * DAY);

type State = {
  known: string[]; // every commit (and annotated tag) walked
  frontier: string[]; // commits whose ancestors still need walking
  queue: string[]; // commits whose checks still need fetching over REST
  pending: Record<string, [since: number, next: number]>; // unfinished (or not started yet) checks
  fetched: Record<string, number>; // sha -> last fetch, to skip webhook duplicates (kept a day)
  walked?: boolean; // the first full walk finished
};

export async function syncChecks(env: Env, job: Job, repo: string, token: string, sha?: string, at = 0) {
  const key = `${repo}/checks`;
  const s: State = { known: [], frontier: [], queue: [], pending: {}, fetched: {}, ...(await stateOf(env, key)) };
  const now = Date.now();
  for (const [k, t] of Object.entries(s.fetched)) if (now - t > DAY) delete s.fetched[k];
  const save = () => putState(env, key, s);

  // Webhook: one commit. Events that arrived before its last fetch are already in it.
  if (sha) {
    if ((s.fetched[sha] ?? 0) > at) return;
    try {
      if (!(await fetchChecks(env, repo, token, sha, s))) s.pending[sha] ??= [now, now];
    } catch (e) {
      if (!(e instanceof Unavailable)) throw e;
      console.warn(`${repo}@${sha} checks: ${e.message}`);
    }
    return save();
  }

  const [owner, name] = repo.split('/');
  const adv = await remote(`https://github.com/${repo}.git`, `x-access-token:${token}`).refs('git-upload-pack');
  if (!adv) return putCoverage(env, `repos/${repo}/checks`, { unavailable: 'repository not found or not readable' });
  const known = new Set(s.known);
  const queued = new Set(s.frontier);
  for (const [tip, ref] of adv.refs) if (ref !== 'HEAD' && !known.has(tip) && !queued.has(tip)) queued.add(tip), s.frontier.push(tip);

  const started = Date.now();
  let stop: string | null = null;
  const budget = (resource: string) => {
    if (Date.now() - started > TIME_BUDGET) stop = 'time';
    else if (quotaLeft(token, resource) < RESERVE) stop = `${resource} quota below ${RESERVE * 100}%`;
    return !stop;
  };
  let walked = 0, fetched = 0, walkStop: string | null = null;
  try {
    // 1. Unfinished commits that are due: one GraphQL request per 100 says which have finished.
    const due = Object.keys(s.pending).filter((c) => s.pending[c][1] <= now);
    for (let i = 0; i < due.length && budget('graphql'); i += 100) {
      const batch = due.slice(i, i + 100).filter((c) => /^[0-9a-f]{40}$/.test(c));
      const q = batch.map((c, j) => `c${j}: object(oid: "${c}") { ... on Commit { ${ROLLUP} } }`).join(' ');
      const repoData = (await graphql(token, `query($owner: String!, $name: String!) { repository(owner: $owner, name: $name) { ${q} } }`, { owner, name })).repository;
      batch.forEach((c, j) => {
        const r: Rollup | null = repoData[`c${j}`];
        const [since] = s.pending[c];
        if (!r) delete s.pending[c]; // gone (force-pushed away and collected)
        else if (hasAny(r) && finished(r)) { delete s.pending[c]; if (!s.queue.includes(c)) s.queue.unshift(c); }
        else if (!hasAny(r) && now - since > DAY) delete s.pending[c]; // no CI on this commit
        else s.pending[c] = [since, nextCheck(since, now)];
      });
    }

    // 2. Walk new commits. A commit is marked known only once its parents are known or queued for walking.
    while (s.frontier.length && budget('graphql')) {
      const oid = s.frontier.at(-1)!;
      if (known.has(oid)) { s.frontier.pop(); continue; }
      const obj = (await graphql(token, HISTORY, { owner, name, oid })).repository?.object;
      s.frontier.pop(); // only now: a failed request leaves it for the next run
      if (obj?.target) { known.add(oid); s.frontier.push(obj.target.oid); continue; } // annotated tag: walked once
      const nodes: any[] = obj?.history?.nodes ?? [];
      const page = new Set(nodes.map((n) => n.oid));
      for (const n of nodes) {
        if (known.has(n.oid)) continue;
        known.add(n.oid);
        walked++;
        for (const p of n.parents.nodes) if (!known.has(p.oid) && !page.has(p.oid)) s.frontier.push(p.oid);
        // Fresh commits may not have CI results yet: watched for a day, like unfinished ones.
        const fresh = s.walked || now - Date.parse(n.committedDate) < 2 * DAY;
        if (hasAny(n)) s.walked ? s.queue.unshift(n.oid) : s.queue.push(n.oid);
        if (hasAny(n) ? !finished(n) : fresh) s.pending[n.oid] ??= [now, now + HOUR];
      }
    }
    if (!s.frontier.length) s.walked = true;

    // 3. REST: suites, runs, annotations, statuses of queued commits, newest first. The GraphQL quota doesn't
    // limit this; the REST quota is known after the first response.
    walkStop = stop;
    if (stop !== 'time') stop = null;
    while (s.queue.length && !stop) {
      const c = s.queue[0];
      try {
        if (!(await fetchChecks(env, repo, token, c, s))) s.pending[c] ??= [now, now + HOUR];
        fetched++;
      } catch (e) {
        if (!gone(e)) throw e; // permission missing: the queue waits for it
        delete s.pending[c];
      }
      s.queue.shift();
      budget('core');
    }
  } catch (e) {
    if (!(e instanceof Unavailable)) throw e;
    return putCoverage(env, `repos/${repo}/checks`, { unavailable: `${e.message} (needs the Checks and Commit statuses permissions)` });
  } finally {
    s.known = [...known];
    await save();
  }
  // Out of time: continue now. Out of quota: the next hourly sweep continues.
  if (stop === 'time' || walkStop === 'time') await env.QUEUE.send(job);
  await putCoverage(env, `repos/${repo}/checks`, {
    commits: known.size, walkedNow: walked, fetchedNow: fetched, walkComplete: !!s.walked,
    toWalk: s.frontier.length, toFetch: s.queue.length, unfinished: Object.keys(s.pending).length, stoppedBy: stop ?? walkStop,
  });
}

/**
 * Stores every check suite, check run (all attempts), annotation and status of a commit; true when all
 * finished. Unavailable (with GitHub's status) only when none of it is readable.
 */
async function fetchChecks(env: Env, repo: string, token: string, sha: string, s: State) {
  const api = `/repos/${repo}`;
  let denied: Unavailable | undefined;
  const get = (path: string, key?: string): Promise<any[] | null> => ghAll(token, `${api}${path}`, { key }).catch((e) => {
    if (!(e instanceof Unavailable)) throw e;
    denied ??= e;
    return null;
  });
  const suites = await get(`/commits/${sha}/check-suites`, 'check_suites');
  const runs = await get(`/commits/${sha}/check-runs?filter=all`, 'check_runs');
  if (runs && suites && suites.length > 1000) { // the per-commit list only covers the newest 1000 suites
    const ids = new Set(runs.map((r) => r.id));
    for (const suite of suites) {
      for (const r of (await get(`/check-suites/${suite.id}/check-runs?filter=all`, 'check_runs')) ?? []) if (!ids.has(r.id)) ids.add(r.id), runs.push(r);
    }
  }
  const annotations: Record<string, unknown> = {};
  for (const r of runs ?? []) if (r.output?.annotations_count) annotations[r.id] = await get(`/check-runs/${r.id}/annotations`);
  const statuses = await get(`/commits/${sha}/statuses`);
  if (!suites && !runs && !statuses) throw denied!;
  await putJson(env, `data/${repo}/checks/${sha}.json`, { sha, suites, runs, annotations, statuses });
  s.fetched[sha] = Date.now();
  // Suites no app ever ran stay "queued" forever: only check runs and statuses count.
  const latest = new Map<string, string>();
  for (const st of [...(statuses ?? [])].reverse()) latest.set(st.context, st.state); // GitHub lists newest first
  return (runs ?? []).every((r) => r.status === 'completed') && ![...latest.values()].includes('pending');
}

/** A commit GitHub no longer has (force-pushed away, garbage-collected): nothing to fetch, ever. */
const gone = (e: unknown) => e instanceof Unavailable && [404, 422].includes(e.status);
