// GitHub Actions history: every workflow run with its jobs, logs (zip) and artifacts (zip), per attempt.
//   data/<repo>/actions/runs/<id>/attempt-<n>.json        run, jobs, artifacts, what was stored
//   data/<repo>/actions/runs/<id>/attempt-<n>-logs.zip
//   data/<repo>/actions/artifacts/<id>.zip
// New runs are found newest first down to the newest run already archived; unfinished runs wait in
// `pending`; re-runs arrive through workflow_run webhooks. GitHub deletes logs and artifacts after their
// retention period (90 days by default): those are recorded as unavailable.

import { ghAll, orNull } from './github.ts';
import type { Env, Job } from './index.ts';
import { download, putCoverage, putJson, putState, stateOf, TIME_BUDGET } from './store.ts';

export async function syncActions(env: Env, job: Job, repo: string, token: string, runId?: number) {
  const key = `${repo}/actions`;
  const state = (await stateOf(env, key)) ?? {};
  // Backfill older attempts once for cursors written by the original latest-attempt-only collector.
  if (state.attemptsVersion !== 1) { state.newest = 0; delete state.pass; state.attemptsVersion = 1; }
  const pending = new Set<number>(state.pending ?? []);
  const get = (id: number) => orNull(ghAll(token, `/repos/${repo}/actions/runs/${id}`));
  const visit = async (run: any) => {
    if (run.status !== 'completed') return void pending.add(run.id);
    pending.delete(run.id);
    for (let attempt = 1; attempt <= run.run_attempt; attempt++) {
      const previous = attempt === run.run_attempt ? run
        : await orNull(ghAll(token, `/repos/${repo}/actions/runs/${run.id}/attempts/${attempt}`));
      if (previous) await archiveRun(env, repo, token, previous);
      else await putJson(env, `data/${repo}/actions/runs/${run.id}/attempt-${attempt}.json`, { unavailable: 'run attempt no longer available at GitHub' });
    }
  };

  if (runId) {
    const run = await get(runId);
    if (run) await visit(run);
    return putState(env, key, { ...state, pending: [...pending] });
  }

  for (const id of [...pending]) {
    const run = await get(id);
    if (run) await visit(run);
    else pending.delete(id); // deleted
  }

  const started = Date.now();
  const newest: number = state.newest ?? 0;
  const pass = state.pass ?? { page: 1, top: newest };
  let archived = 0;
  for (;;) {
    const page = await orNull(ghAll(token, `/repos/${repo}/actions/runs?page=${pass.page}`, { key: 'workflow_runs', onePage: true, cache: env.BUCKET }));
    if (!page) return putCoverage(env, `repos/${repo}/actions`, { unavailable: 'Actions not readable (permission, or Actions off)' });
    let done = page.length < 100;
    for (const run of page) {
      if (run.id <= newest) { done = true; break; }
      pass.top = Math.max(pass.top, run.id);
      await visit(run);
      archived++;
    }
    if (done) break;
    pass.page++;
    if (Date.now() - started > TIME_BUDGET) {
      await putState(env, key, { newest, pending: [...pending], pass, attemptsVersion: 1 });
      await env.QUEUE.send(job);
      return putCoverage(env, `repos/${repo}/actions`, { archived, pending: pending.size, more: true, attemptsVersion: 1 });
    }
  }
  await putState(env, key, { newest: pass.top, pending: [...pending], attemptsVersion: 1 });
  await putCoverage(env, `repos/${repo}/actions`, { archived, pending: pending.size, newestRun: pass.top, more: false, attemptsVersion: 1 });
}

async function archiveRun(env: Env, repo: string, token: string, run: any) {
  const base = `data/${repo}/actions/runs/${run.id}/attempt-${run.run_attempt}`;
  const prev = await (await env.BUCKET.get(`${base}.json`))?.json<any>();
  if (prev?.run?.updated_at === run.updated_at) return;
  const api = `/repos/${repo}/actions/runs/${run.id}`;
  const jobs = await orNull(ghAll(token, `${api}/attempts/${run.run_attempt}/jobs?filter=all`, { key: 'jobs' }));
  const logs = await download(env, token, `${api}/attempts/${run.run_attempt}/logs`, `${base}-logs.zip`, 'application/zip');
  const artifacts: any[] = (await orNull(ghAll(token, `${api}/artifacts`, { key: 'artifacts' }))) ?? [];
  for (const a of artifacts) {
    a.backup = a.expired ? 'expired at GitHub' : await download(env, token, `/repos/${repo}/actions/artifacts/${a.id}/zip`, `data/${repo}/actions/artifacts/${a.id}.zip`, 'application/zip');
  }
  await putJson(env, `${base}.json`, { run, jobs, logs, artifacts });
}
