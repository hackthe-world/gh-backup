// R2 helpers shared by the collectors: versioned JSON, sync state, coverage manifests, resumable steps,
// downloads (release files, Actions logs/artifacts) and attachments referenced from Markdown bodies.

import { hex, putStream } from './git.ts';
import { gh, RateLimited, Unavailable } from './github.ts';
import type { Env, Job } from './index.ts';

const enc = new TextEncoder();
/** Wall time a job spends before handing the rest to a follow-up message (consumers get 15 minutes). */
export const TIME_BUDGET = 10 * 60e3;

export async function stateOf(env: Env, key: string): Promise<any> {
  return (await env.BUCKET.get(`state/${key}.json`))?.json();
}

export const putState = (env: Env, key: string, value: unknown) => env.BUCKET.put(`state/${key}.json`, JSON.stringify(value));

/**
 * Latest payload at `key`, and every distinct payload ever observed at history/<key>/<sha256>.json
 * (edits that don't change GitHub's updated_at, metadata changes). Unchanged payloads aren't rewritten.
 */
export async function putJson(env: Env, key: string, value: unknown) {
  const json = JSON.stringify(value);
  const sha256 = hex(await crypto.subtle.digest('SHA-256', enc.encode(json)));
  if ((await env.BUCKET.head(key))?.customMetadata?.sha256 === sha256) return;
  const options = { httpMetadata: { contentType: 'application/json' }, customMetadata: { sha256 } };
  if (!env.ARTIFACTS) await env.BUCKET.put(`history/${key}/${sha256}.json`, json, options);
  await env.BUCKET.put(key, json, options);
}

/** coverage/<scope>.json: what a collector stored, what GitHub wouldn't give it (and why), what failed. */
export const putCoverage = (env: Env, scope: string, items: Record<string, unknown>) =>
  env.BUCKET.put(`coverage/${scope}.json`, JSON.stringify({ at: new Date().toISOString(), ...items }, null, 1), { httpMetadata: { contentType: 'application/json' } });

export type Step = [name: string, fn: () => Promise<unknown>];

/**
 * Runs collection steps in order and records each one's outcome in coverage/<scope>.json. Resumable:
 * after a rate limit, or when the time budget runs out (the job re-queues itself), the next run continues
 * at the step that was interrupted. Unavailable endpoints are recorded, not retried; other errors are
 * recorded and retried by the next sweep. notCollected: categories this scope has that nothing collects, and why.
 */
export async function runSteps(env: Env, job: Job, scope: string, steps: Step[], notCollected?: Record<string, string>) {
  const state = (await stateOf(env, `steps/${scope}`)) ?? {};
  const items: Record<string, unknown> = state.next ? state.items : {};
  const started = Date.now();
  for (let i = state.next ?? 0; i < steps.length; i++) {
    if (Date.now() - started > TIME_BUDGET) {
      await putState(env, `steps/${scope}`, { next: i, items });
      await env.QUEUE.send(job);
      return;
    }
    const [name, fn] = steps[i];
    try {
      const got = await fn();
      items[name] = { ok: got ?? true };
    } catch (e) {
      if (e instanceof RateLimited) {
        await putState(env, `steps/${scope}`, { next: i, items });
        throw e;
      }
      if (e instanceof Unavailable) items[name] = { unavailable: e.message };
      else {
        console.error(scope, name, String(e));
        items[name] = { error: String(e) };
      }
    }
  }
  await putCoverage(env, scope, { steps: items, notCollected });
  await putState(env, `steps/${scope}`, { at: Date.now() });
}

/**
 * Streams a GitHub API download (it answers with a redirect to a short-lived signed URL, fetched without
 * our token) into R2. Existing keys are skipped. Returns 'stored', or why GitHub doesn't have it anymore.
 */
export async function download(env: Env, token: string, path: string, key: string, contentType?: string) {
  if (await env.BUCKET.head(key)) return 'stored';
  // Actions download endpoints require JSON Accept even though their redirect returns a ZIP.
  const res = await gh(token, path, { accept: path.includes('/actions/') ? 'application/vnd.github+json' : 'application/octet-stream', redirect: 'manual' });
  const file = res.status >= 300 && res.status < 400 ? await fetch(res.headers.get('location')!) : res;
  if ([403, 404, 410].includes(file.status)) return `unavailable at GitHub: ${file.status}`;
  if (!file.ok || !file.body) throw new Error(`${path}: ${file.status}`);
  await putStream(env.BUCKET, key, file.body, contentType ? { httpMetadata: { contentType } } : {});
  return 'stored';
}

// Files and images pasted into issues, pull requests, comments, discussions and releases. Bodies link
// github.com/user-attachments/... (private repos: only with a browser session); the rendered HTML from the
// API (body_html, bodyHTML) carries short-lived signed URLs for the same files, so both are tried.
const ATTACHMENT = /https:\/\/(?:github\.com\/(?:user-attachments\/(?:assets|files)|[\w.-]+\/[\w.-]+\/(?:assets|files)\/\d+)|(?:private-)?user-images\.githubusercontent\.com|objects\.githubusercontent\.com\/github-production-(?:repository-file|user-asset)-[\w-]+)\/[^\s"'<>()\]]+/g;
const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/;

/** Downloads every attachment the texts reference to <prefix>/attachments/<id>; returns what failed. */
export async function saveAttachments(env: Env, prefix: string, texts: unknown[]) {
  const byId = new Map<string, string[]>();
  for (const text of texts) {
    if (typeof text !== 'string') continue;
    for (const raw of text.match(ATTACHMENT) ?? []) {
      const url = raw.replace(/&amp;/g, '&');
      const path = new URL(url).pathname;
      const id = path.match(UUID)?.[0] ?? hex(await crypto.subtle.digest('SHA-256', enc.encode(path))).slice(0, 32);
      const urls = byId.get(id) ?? [];
      // Signed URLs first: they work for private repositories too, but only for a few minutes.
      if (!urls.includes(url)) url.includes('jwt=') ? urls.unshift(url) : urls.push(url);
      byId.set(id, urls);
    }
  }
  const failed: string[] = [];
  let stored = 0;
  for (const [id, urls] of byId) {
    const key = `${prefix}/attachments/${id}`;
    if (await env.BUCKET.head(key)) { stored++; continue; }
    let ok = false;
    for (const url of urls) {
      const res = await fetch(url, { headers: { 'user-agent': 'gh-backup' } });
      if (!res.ok || !res.body || res.headers.get('content-type')?.startsWith('text/html')) { await res.body?.cancel(); continue; }
      const original = urls.find((u) => !u.includes('jwt=')) ?? url.split('?')[0];
      await putStream(env.BUCKET, key, res.body, { httpMetadata: { contentType: res.headers.get('content-type') ?? undefined }, customMetadata: { url: original } });
      ok = true;
      break;
    }
    if (ok) stored++;
    else failed.push(urls.find((u) => !u.includes('jwt=')) ?? urls[0].split('?')[0]);
  }
  return { stored, failed };
}
