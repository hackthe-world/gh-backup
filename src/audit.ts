// Private, queue-triggered verification. No HTTP route; never reads auth/ or backup payloads.
import type { Env } from './index.ts';
import { KINDS } from './sync.ts';
import { hex } from './git.ts';

export async function audit(env: Env) {
  const list = async (prefix: string) => {
    const objects: R2Object[] = [];
    let cursor: string | undefined;
    do {
      const page = await env.BUCKET.list({ prefix, cursor, include: ['customMetadata'] });
      objects.push(...page.objects);
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
    return objects;
  };
  const inventory: Record<string, string[]> = {};
  for (const o of await list('state/installations/')) {
    const s = await (await env.BUCKET.get(o.key))!.json<any>();
    inventory[s.account ?? o.key] = s.repos ?? [];
  }
  const coverage: Record<string, any> = {};
  for (const o of await list('coverage/')) coverage[o.key] = await (await env.BUCKET.get(o.key))!.json();
  const missing: string[] = [];
  for (const repos of Object.values(inventory)) for (const repo of repos) for (const kind of KINDS) {
    const key = `coverage/repos/${repo}/${kind}.json`;
    if (!coverage[key]) missing.push(key);
  }
  const unfinished: Record<string, any> = {};
  for (const [key, value] of Object.entries(coverage)) {
    if (value.more || value.partialScan || value.pendingDownloads || value.toWalk || value.toFetch || value.walkComplete === false) unfinished[key] = value;
  }
  const errors: { key: string; step?: string; error: unknown }[] = [];
  const unavailable: { key: string; step?: string; reason: unknown }[] = [];
  for (const [key, value] of Object.entries(coverage)) {
    if (value.error) errors.push({ key, error: value.error });
    if (value.unavailable) unavailable.push({ key, reason: value.unavailable });
    for (const [step, result] of Object.entries(value.steps ?? {}) as [string, any][]) {
      if (result.error) errors.push({ key, step, error: result.error });
      if (result.unavailable) unavailable.push({ key, step, reason: result.unavailable });
    }
  }
  const bundles = await list('repos/');
  const artifactKeys = new Set([...Object.values(inventory).flat(), ...bundles.map(o => o.key.slice(6, o.key.lastIndexOf('/')))]);
  const artifactUnsupported: { key: string; reason: string; snapshot: string; bytes: number }[] = [];
  for (const key of artifactKeys) {
    const c = coverage[`coverage/artifacts/${key}.json`];
    if (c?.unsupported && c.snapshot) {
      const snapshot = await env.BUCKET.head(c.snapshot);
      if (snapshot && c.refsHash && snapshot.customMetadata?.refsHash === c.refsHash) artifactUnsupported.push({ key, reason: c.reason, snapshot: c.snapshot, bytes: snapshot.size });
    }
  }
  const supportedExceptions = new Set(artifactUnsupported.map(x => x.key));
  const missingArtifacts = [...artifactKeys].filter(key => !coverage[`coverage/artifacts/${key}.json`]?.verified && !supportedExceptions.has(key));
  const states: Record<string, any> = {};
  for (const o of await list('state/steps/')) {
    const s = await (await env.BUCKET.get(o.key))!.json<any>();
    if (s.next) states[o.key] = { next: s.next };
  }
  const legacyCleanup = await (await env.BUCKET.get('state/artifacts-legacy-cleanup.json'))?.json<any>();
  for (const error of legacyCleanup?.errors ?? []) errors.push({ key: 'state/artifacts-legacy-cleanup.json', error: JSON.stringify(error) });
  const exportIndexes = await list('state/artifact-objects/');
  const exportMigration = await (await env.BUCKET.get('state/artifacts-export-migration.json'))?.json<any>();
  if (exportMigration?.error) errors.push({ key: 'state/artifacts-export-migration.json', error: exportMigration.error });
  const exportFallbacks = exportIndexes.filter(o => o.customMetadata?.backend === 'r2').map(o => ({ key: o.key, reason: o.customMetadata?.reason, size: o.customMetadata?.size }));
  const imported = await list('state/artifacts-export-migrated/');
  const historicalFallbacks = imported.filter(o => o.customMetadata?.backend === 'r2');
  const indexes = new Set(exportIndexes.map(o => o.key));
  const importedKeys = new Set(imported.map(o => o.key));
  const importedMetadata = new Map(imported.map(o => [o.key, o.customMetadata]));
  const indexMetadata = new Map(exportIndexes.map(o => [o.key, o.customMetadata]));
  const exceptions = new Set(historicalFallbacks.map(o => o.key));
  let expectedExports = 0, unimportedExports = 0, sourceExportBytes = 0;
  const missingExportSamples: string[] = [];
  const hash = async (key: string) => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(key)));
  for (const prefix of ['account/', 'app/', 'data/', 'history/', 'lfs/', 'orgs/', 'packages/']) {
    for (const object of await list(prefix)) {
      if (object.key.startsWith('history/artifacts/')) continue;
      expectedExports++; sourceExportBytes += object.size;
      const old = object.key.match(/^history\/(.+)\/([a-f0-9]{64})\.json$/);
      const index = `state/artifact-objects/${await hash(old?.[1] ?? object.key)}/${old ? 'r2-history' : 'main'}.json`;
      // Each legacy version needs its own marker, even when its logical history repo already exists.
      const marker = `state/artifacts-export-migrated/${await hash(object.key)}.json`;
      const proof = importedMetadata.get(marker);
      const nativeVersion = !!old && proof?.layout === 'trees-v2' && proof.backend === 'artifacts' && proof.sha256 === old[2] && !!proof.commit;
      const present = env.EXPORT_LAYOUT === 'trees-v2'
        ? old ? nativeVersion || proof?.layout === 'trees-v2' && proof.backend === 'r2' : indexMetadata.get(index)?.layout === 'trees-v2'
        : indexes.has(index) && (!old || importedKeys.has(marker)) || exceptions.has(marker);
      if (!present) {
        unimportedExports++; if (missingExportSamples.length < 20) missingExportSamples.push(object.key);
      }
    }
  }
  const report = { at: new Date().toISOString(), inventory, missing, missingArtifacts, artifactUnsupported, unfinished, errors, unavailable, exportMigration, exportFallbacks, missingExportSamples,
    legacyCleanup, activeSteps: states, coverage, bundles: bundles.map(o => ({ key: o.key, size: o.size })),
    summary: { repositories: Object.values(inventory).flat().length, manifests: Object.keys(coverage).length,
      missing: missing.length, unfinished: Object.keys(unfinished).length, errors: errors.length,
      unavailable: unavailable.length, activeSteps: Object.keys(states).length,
      snapshots: bundles.length, snapshotBytes: bundles.reduce((s, o) => s + o.size, 0),
      artifactsVerified: artifactKeys.size - missingArtifacts.length - artifactUnsupported.length, missingArtifacts: missingArtifacts.length, artifactUnsupported: artifactUnsupported.length,
      exportIndexes: exportIndexes.length, exportFallbacks: exportFallbacks.length, exportMigrationComplete: exportMigration?.complete === true,
      nativeTreeIndexes: exportIndexes.filter(o => o.customMetadata?.layout === 'trees-v2').length,
      nativeTreeRepositories: (await list('state/artifact-trees/')).length,
      expectedExports, unimportedExports, sourceExportBytes, historicalFallbacks: historicalFallbacks.length,
      legacyCleanupComplete: legacyCleanup?.complete === true, legacyCleanupNeedsReview: legacyCleanup?.needsReview === true, account: !!coverage['coverage/account.json'] } };
  const body = JSON.stringify(report);
  await env.BUCKET.put('audit/latest.json', body, { customMetadata: { summary: JSON.stringify(report.summary) } });
  // The management API exposes metadata even when its connector cannot decode object downloads.
  // Chunks contain only audit records, never auth tokens or collected user payloads.
  const generation = Date.now().toString();
  // Avoid duplicating every step's failure text in this management view, keeping subrequests bounded.
  const view = JSON.stringify({ ...report, coverage: Object.fromEntries(Object.entries(coverage).map(([key, v]) => {
    const { steps, notCollected, ...counters } = v;
    return [key, { ...counters, steps: key === 'coverage/account.json' ? steps : steps ? Object.keys(steps).length : undefined, notCollected }];
  })) }).replace(/[\u007f-\uffff]/g, c => `\\u${c.charCodeAt(0).toString(16).padStart(4, '0')}`);
  for (let n = 0; n < view.length; n += 1400) {
    await env.BUCKET.put(`audit/read/${generation}/${String(n / 1400).padStart(5, '0')}`, '', { customMetadata: { json: view.slice(n, n + 1400) } });
  }
  await env.BUCKET.put('audit/index', '', { customMetadata: { generation, chunks: String(Math.ceil(view.length / 1400)), summary: JSON.stringify(report.summary) } });
  console.log('backup-audit', JSON.stringify(report.summary));
}
