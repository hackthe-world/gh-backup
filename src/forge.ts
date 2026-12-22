// The forge (optional): private mirror repositories under FORGE_OWNER, authenticated with an
// forge PAT. Git goes over smart HTTP (git.ts); issues, pull requests, discussions, releases and
// wiki pages go through the forge's mirror import API (POST /api/repos/{owner}/{repo}/mirror).

import { remote } from './git.ts';
import type { Env } from './index.ts';

/** Forge repo name for a GitHub "owner/repo": owner.repo (GitHub owners have no dots; the forge forbids "--"). */
export function forgeName(full: string) {
  const name = full.replace('/', '.').replace(/--/g, '-_');
  if (name.length <= 100) return name;
  let h = 2166136261; // FNV-1a keeps over-long names unique
  for (const c of name) h = Math.imul(h ^ c.charCodeAt(0), 16777619);
  return `${name.slice(0, 91)}.${(h >>> 0).toString(16).padStart(8, '0')}`;
}

export function forge(env: Env) {
  const base = `/api/repos/${env.FORGE_OWNER}`;
  const call = async (path: string, init: RequestInit = {}) => {
    const res = await fetch(`${env.FORGE_ORIGIN}${path}`, {
      ...init,
      headers: {
        authorization: `Bearer ${env.FORGE_TOKEN}`,
        'user-agent': 'gh-backup',
        ...(typeof init.body === 'string' ? { 'content-type': 'application/json' } : {}),
        ...(init.headers as Record<string, string>),
      },
    });
    return res;
  };
  const ok = async (res: Response) => {
    if (!res.ok) throw new Error(`forge ${res.url}: ${res.status} ${await res.text()}`);
    return res;
  };
  const json = async (path: string, init: RequestInit = {}) => (await ok(await call(path, init))).json<any>();

  const same = (a: string | null | undefined, b: string) => a?.toLowerCase() === b.toLowerCase();
  // Repositories this backup created, by forge id: a crash between creating one and marking it as a mirror
  // must not look like someone else's repository.
  const createdKey = (name: string) => `state/forge/${name.toLowerCase()}.json`;

  return {
    /**
     * Make sure FORGE_OWNER/name exists, is private and is marked as a mirror of `source`. A repository of
     * that name this backup didn't create, or that mirrors something else, is never taken over.
     */
    async ensure(name: string, source: string, defaultBranch?: string) {
      const got = await call(`${base}/${name}`);
      let repo: any;
      if (got.status === 404) {
        // ponytail: two jobs creating the same mirror at once: the loser's 409 fails it, its retry finds the repo
        ({ repository: repo } = await json('/api/repos', {
          method: 'POST',
          body: JSON.stringify({ name, owner: env.FORGE_OWNER, ownerType: env.FORGE_OWNER_TYPE, visibility: 'private', description: `Mirror of ${source}`, defaultBranch }),
        }));
        await env.BUCKET.put(createdKey(name), JSON.stringify({ id: repo.id, source }));
      } else {
        repo = (await (await ok(got)).json<any>()).repository;
      }
      if (!same(repo.name, name)) throw new Error(`forge: ${name} now redirects to ${repo.name}; not mirroring ${source} into it`);
      if (!same(repo.mirror_of, source)) {
        const created = await (await env.BUCKET.get(createdKey(name)))?.json<{ id: number }>();
        if (repo.mirror_of || created?.id !== repo.id) throw new Error(`forge: ${env.FORGE_OWNER}/${name} already exists and isn't a mirror of ${source}; refusing to take it over`);
        await json(`${base}/${name}/mirror`, { method: 'POST', body: JSON.stringify({ source }) });
        repo.mirror_of = source;
      }
      if (repo.visibility !== 'private') {
        await json(`${base}/${name}`, { method: 'PATCH', body: JSON.stringify({ visibility: 'private' }) });
        repo.visibility = 'private';
      }
      return repo as { id: number; name: string; default_branch: string; description: string; mirror_of: string; visibility: string };
    },
    /** The source was renamed or transferred: rename its mirror (the forge redirects the old name). */
    async rename(from: string, to: string, oldSource: string, source: string) {
      const got = await call(`${base}/${from}`);
      if (got.status === 404) return;
      const repo = (await (await ok(got)).json<any>()).repository;
      if (!same(repo.name, from) || !same(repo.mirror_of, oldSource)) return; // already renamed, or not our mirror
      await json(`${base}/${from}`, { method: 'PATCH', body: JSON.stringify({ name: to }) });
      await json(`${base}/${to}/mirror`, { method: 'POST', body: JSON.stringify({ source }) });
      const created = await env.BUCKET.get(createdKey(from));
      if (created) await env.BUCKET.put(createdKey(to), await created.text());
    },
    git: (name: string) => remote(`${env.FORGE_ORIGIN}/${env.FORGE_OWNER}/${name}.git`, `x:${env.FORGE_TOKEN}`),
    /** POST /mirror; returns the forge's releases ({id, tag, assets}). */
    import: (name: string, body: object) => json(`${base}/${name}/mirror`, { method: 'POST', body: JSON.stringify(body) }),
    get: (path: string) => json(`${base}${path}`),
    raw: async (path: string) => (await ok(await call(`${base}${path}`))).text(),
    patch: (name: string, body: object) => json(`${base}/${name}`, { method: 'PATCH', body: JSON.stringify(body) }),
    putAsset: async (name: string, release: number, asset: string, body: ReadableStream, size: number, type: string) =>
      ok(await call(`${base}/${name}/releases/${release}/assets/${encodeURIComponent(asset)}`, {
        method: 'PUT',
        headers: { 'content-length': String(size), 'content-type': type },
        body,
      })),
    deleteAsset: async (name: string, release: number, asset: string) =>
      ok(await call(`${base}/${name}/releases/${release}/assets/${encodeURIComponent(asset)}`, { method: 'DELETE' })),
    /** Git LFS batch API of the mirror (basic transfer). */
    lfs: (name: string, operation: 'upload', objects: { oid: string; size: number }[]) =>
      json(`/${env.FORGE_OWNER}/${name}.git/info/lfs/objects/batch`, {
        method: 'POST',
        headers: { accept: 'application/vnd.git-lfs+json', 'content-type': 'application/vnd.git-lfs+json', authorization: 'Basic ' + btoa(`x:${env.FORGE_TOKEN}`) },
        body: JSON.stringify({ operation, transfers: ['basic'], objects }),
      }),
  };
}
