// Private GitHub backup: native Git history and export file trees in Cloudflare Artifacts.
// R2 retains runtime state, unsupported payloads, and existing recovery snapshots.
// The optional legacy forge integration is inactive in production.
// Triggers: hourly cron sweeps everything; GitHub webhooks sync just what changed.
// The only route is POST /webhook, authenticated by GitHub's HMAC signature. The bucket has no public access.

import { appJwt, ghAll, RateLimited } from './github.ts';
import { KINDS, run } from './sync.ts';
import { audit } from './audit.ts';
import { cleanupLegacy } from './cleanup.ts';
import { migrateArtifacts, storageEnv } from './artifact-store.ts';

export interface Env {
  BUCKET: R2Bucket;
  ARTIFACTS?: Artifacts;
  EXPORT_LAYOUT?: string;
  QUEUE: Queue<Job>;
  LOCKS: DurableObjectNamespace;
  APP_ID: string;
  APP_PRIVATE_KEY: string; // PKCS#8 PEM (see README)
  APP_CLIENT_ID: string;
  APP_CLIENT_SECRET?: string; // refreshes the linked user token
  WEBHOOK_SECRET: string;
  FORGE_ORIGIN: string;
  FORGE_OWNER: string;
  FORGE_OWNER_TYPE: 'user' | 'org';
  FORGE_TOKEN?: string; // forge PAT that can create repos under FORGE_OWNER
  CLASSIC_TOKEN?: string; // optional classic PAT (read:packages, notifications): GitHub Apps can't read Packages or notifications
}

export type Kind = (typeof KINDS)[number];
export type Job =
  | { inst: number } // sweep: every repo of the installation, every kind
  | { inst: number; org: string }
  | { inst: number; repo: string; kind: Kind; number?: number; sha?: string; at?: number } // number: issue/PR, or Actions run id; sha, at: a commit's checks, webhook time
  | { account: true }
  | { audit: true }
  | { migrateArtifacts: true; after?: string }
  | { cleanupLegacyArtifacts: true };

const enc = new TextEncoder();
const dec = new TextDecoder();
const SWEEP_ACTIONS = ['created', 'added', 'unsuspend', 'new_permissions_accepted'];
const LEASE_MS = 16 * 60e3; // a queue consumer runs at most 15 minutes

// Webhook event -> what to sync. Unlisted events wait for the hourly sweep.
const EVENT_KINDS: Record<string, Kind[]> = {
  push: ['git', 'lfs', 'checks'], create: ['git', 'lfs'], delete: ['git'],
  issues: ['threads'], issue_comment: ['threads'], sub_issues: ['threads'], issue_dependencies: ['threads'],
  pull_request: ['threads', 'git'], pull_request_review: ['threads'], pull_request_review_comment: ['threads'], pull_request_review_thread: ['threads'],
  discussion: ['discussions'], discussion_comment: ['discussions'],
  release: ['releases'],
  gollum: ['wiki'],
  workflow_run: ['actions'], workflow_job: ['actions'],
  check_suite: ['checks'], check_run: ['checks'], status: ['checks'],
  repository: ['meta'], label: ['meta'], milestone: ['meta'], member: ['meta'], public: ['meta'], star: ['meta'], watch: ['meta'],
  fork: ['meta'], branch_protection_rule: ['meta'], branch_protection_configuration: ['meta'], repository_ruleset: ['meta'],
  deploy_key: ['meta'], deployment: ['meta'], deployment_status: ['meta'], deployment_protection_rule: ['meta'],
  page_build: ['meta'], commit_comment: ['meta'], custom_property_values: ['meta'], repository_advisory: ['meta'],
  dependabot_alert: ['meta'], code_scanning_alert: ['meta'], secret_scanning_alert: ['meta'], secret_scanning_alert_location: ['meta'],
  security_and_analysis: ['meta'], repository_vulnerability_alert: ['meta'], meta: ['meta'],
};
// Organization-level events re-collect the organization.
const ORG_EVENTS = ['organization', 'team', 'membership', 'org_block', 'projects_v2', 'projects_v2_item', 'projects_v2_status_update', 'package', 'registry_package', 'custom_property'];

export default {
  async fetch(req, env) {
    env = storageEnv(env);
    if (req.method !== 'POST' || new URL(req.url).pathname !== '/webhook') return new Response(null, { status: 404 });
    const body = await req.arrayBuffer();
    if (!(await verifySignature(env.WEBHOOK_SECRET, body, req.headers.get('x-hub-signature-256'))))
      return new Response(null, { status: 401 });

    const event = req.headers.get('x-github-event') ?? '';
    const p = JSON.parse(dec.decode(body));
    const inst = p.installation?.id;
    if (!inst) return new Response('ignored');
    const repo = p.repository?.full_name;
    // Sweeps also notice renames and transfers (by repository id) and new repositories.
    if ((event.startsWith('installation') && SWEEP_ACTIONS.includes(p.action)) || (event === 'repository' && ['renamed', 'transferred'].includes(p.action))) {
      await env.QUEUE.send({ inst });
      return new Response('queued', { status: 202 });
    }
    if (event === 'repository' && p.action === 'deleted') {
      // Backups are kept; this records when the source went away.
      await env.BUCKET.put(`data/${repo}/meta/deleted/${new Date().toISOString()}.json`, JSON.stringify(p));
      return new Response('recorded');
    }
    if (ORG_EVENTS.includes(event) && p.organization?.login) {
      await env.QUEUE.send({ inst, org: p.organization.login });
      return new Response('queued', { status: 202 });
    }
    const kinds = EVENT_KINDS[event];
    if (!repo || !kinds) return new Response('ignored');
    const number = p.issue?.number ?? p.pull_request?.number;
    const runId = p.workflow_run?.id ?? p.workflow_job?.run_id;
    const sha = p.check_suite?.head_sha ?? p.check_run?.head_sha ?? (event === 'status' ? p.sha : undefined);
    await env.QUEUE.sendBatch(kinds.map((kind) => (
      kind === 'checks' && sha
        // A burst of check events for one commit becomes one fetch (the job skips events it already covers).
        ? { body: { inst, repo, kind, sha, at: Date.now() }, delaySeconds: 60 }
        : { body: kind === 'threads' && number ? { inst, repo, kind, number } : kind === 'actions' && runId ? { inst, repo, kind, number: runId } : { inst, repo, kind } }
    )));
    return new Response('queued', { status: 202 });
  },

  async scheduled(_, env) {
    if (!env.APP_ID || !env.APP_PRIVATE_KEY) {
      console.log('GitHub App is not configured yet; hourly sweep skipped');
      return;
    }
    const installs = await ghAll(await appJwt(env), '/app/installations');
    const jobs: Job[] = [{ account: true }, ...installs.map((i: any) => ({ inst: i.id }))];
    if (env.EXPORT_LAYOUT === 'trees-v2') {
      const migration = await (await env.BUCKET.get('state/artifacts-export-migration.json'))?.json<any>();
      if (migration && !migration.complete && Date.now() - Date.parse(migration.at) > 20 * 60e3) jobs.push({ migrateArtifacts: true });
      const cleanup = await (await env.BUCKET.get('state/artifacts-legacy-cleanup.json'))?.json<any>();
      if (cleanup && !cleanup.complete && !cleanup.needsReview && Date.now() - Date.parse(cleanup.at) > 20 * 60e3) jobs.push({ cleanupLegacyArtifacts: true });
    }
    for (let i = 0; i < jobs.length; i += 100) await env.QUEUE.sendBatch(jobs.slice(i, i + 100).map((body) => ({ body })));
  },

  async queue(batch, env) {
    for (const m of batch.messages) {
      // One job per scope at a time: overlapping jobs could move cursors backwards or import stale data.
      const lock = env.LOCKS.get(env.LOCKS.idFromName(scope(m.body)));
      const holder = crypto.randomUUID();
      if (!(await lease(lock, holder, LEASE_MS))) {
        await env.QUEUE.send(m.body, { delaySeconds: 30 + Math.floor(Math.random() * 30) });
        m.ack();
        continue;
      }
      try {
        if ('cleanupLegacyArtifacts' in m.body) await cleanupLegacy(env);
        else if ('migrateArtifacts' in m.body) await migrateArtifacts(env, m.body.after);
        else if ('audit' in m.body) await audit(env);
        else await run(env, m.body);
        m.ack();
      } catch (e) {
        if ('migrateArtifacts' in m.body) {
          const key = 'state/artifacts-export-migration.json';
          const current = await (await env.BUCKET.get(key))?.json<any>();
          await env.BUCKET.put(key, JSON.stringify({ ...current, error: String(e), errorAt: new Date().toISOString() }));
        }
        if (e instanceof RateLimited) {
          // Not a failure: come back when GitHub allows it, without spending a retry. Queues delay at most 12h.
          console.warn(JSON.stringify(m.body), e.message);
          await env.QUEUE.send(m.body, { delaySeconds: Math.min(e.seconds, 43200) });
          m.ack();
          continue;
        }
        console.error(JSON.stringify(m.body), String(e), e instanceof Error ? e.stack : '');
        m.retry({ delaySeconds: 60 }); // ponytail: no DLQ, the next hourly sweep retries anything that gave up
      } finally {
        await lease(lock, holder, 0);
      }
    }
  },
} satisfies ExportedHandler<Env, Job>;

/** What a job must not run concurrently with: itself, for the same repository/kind, org or account. */
export function scope(job: Job) {
  if ('cleanupLegacyArtifacts' in job) return 'cleanup-legacy-artifacts';
  if ('migrateArtifacts' in job) return 'migrate-artifacts';
  if ('audit' in job) return 'audit';
  if ('account' in job) return 'account';
  if ('org' in job) return `org:${job.org.toLowerCase()}`;
  if ('repo' in job) return `repo:${job.repo.toLowerCase()}:${job.kind}`;
  return `sweep:${job.inst}`;
}

/** Take (ms > 0) or give back (ms = 0) a lease; false when someone else holds it. */
export async function lease(lock: { fetch(req: Request): Promise<Response> }, holder: string, ms: number) {
  const res = await lock.fetch(new Request('https://lock/', { method: 'POST', body: JSON.stringify({ holder, ms }) }));
  return res.ok;
}

/**
 * A lease per name (env.LOCKS.idFromName). Expires on its own, so a crashed job can't hold it forever.
 * ponytail: fetch-based rather than RPC so Node tests can load this module without `cloudflare:workers`.
 */
export class Lock {
  storage: DurableObjectStorage;
  constructor(state: DurableObjectState) {
    this.storage = state.storage;
  }
  async fetch(req: Request) {
    const { holder, ms } = await req.json<{ holder: string; ms: number }>();
    const current = await this.storage.get<{ holder: string; until: number }>('lease');
    if (ms === 0) {
      if (current?.holder === holder) await this.storage.delete('lease');
      return new Response('released');
    }
    if (current && current.holder !== holder && current.until > Date.now()) return new Response('held', { status: 409 });
    await this.storage.put('lease', { holder, until: Date.now() + ms });
    return new Response('ok');
  }
}

export async function verifySignature(secret: string, body: ArrayBuffer, header: string | null) {
  const sig = header?.match(/^sha256=([0-9a-f]{64})$/)?.[1];
  if (!sig || !secret) return false;
  const key = await crypto.subtle.importKey('raw', enc.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['verify']);
  return crypto.subtle.verify('HMAC', key, Uint8Array.from(sig.match(/../g)!, (h) => parseInt(h, 16)), body);
}
