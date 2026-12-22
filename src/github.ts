// GitHub API: GitHub App auth (installation tokens for repositories and orgs, a linked user token for
// account-level data), REST pagination, GraphQL, and rate limits.

import { hex } from './git.ts';
import type { Env } from './index.ts';

const enc = new TextEncoder();

/** Thrown when GitHub says to back off; the queue re-delivers the job after `seconds`. */
export class RateLimited extends Error {
  seconds: number;
  constructor(seconds: number) {
    super(`GitHub rate limit, retrying in ${seconds}s`);
    this.seconds = seconds;
  }
}

export async function gh(token: string, path: string, init: RequestInit & { accept?: string } = {}): Promise<Response> {
  const { accept, ...rest } = init;
  const res = await fetch(path.startsWith('https://') ? path : `https://api.github.com${path}`, {
    ...rest,
    headers: {
      authorization: `Bearer ${token}`,
      accept: accept ?? 'application/vnd.github+json',
      'user-agent': 'gh-backup',
      'x-github-api-version': '2022-11-28',
      ...(rest.headers as Record<string, string>),
    },
  });
  if ((res.status === 403 || res.status === 429) && (res.headers.get('x-ratelimit-remaining') === '0' || res.headers.has('retry-after'))) {
    const wait = Number(res.headers.get('retry-after')) || Number(res.headers.get('x-ratelimit-reset')) - Date.now() / 1000;
    throw new RateLimited(Math.ceil(Math.max(wait, 60)));
  }
  const limit = Number(res.headers.get('x-ratelimit-limit'));
  if (limit) quota.set(`${res.headers.get('x-ratelimit-resource') ?? 'core'} ${token}`, { left: Number(res.headers.get('x-ratelimit-remaining')) / limit, reset: Number(res.headers.get('x-ratelimit-reset')) * 1000 || Date.now() + 3600e3 });
  return res;
}

// ponytail: per isolate, keyed by token (installation tokens rotate hourly, so it stays small)
const quota = new Map<string, { left: number; reset: number }>();
/** Share of this token's hourly quota left at its last response (1 when unknown or reset since). Backfills stop early with it. */
export function quotaLeft(token: string, resource = 'core') {
  const q = quota.get(`${resource} ${token}`);
  return q && q.reset > Date.now() ? q.left : 1;
}

export async function ghJson(token: string, path: string, init: RequestInit = {}): Promise<any> {
  const res = await gh(token, path, init);
  if (!res.ok) throw new Error(`GitHub ${path}: ${res.status} ${await res.text()}`);
  return res.json();
}

/**
 * Thrown when an endpoint isn't available to this token: feature off, plan too small, permission not
 * granted, or the resource is gone. Collectors record it in the coverage manifest instead of failing.
 */
export class Unavailable extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}
const UNAVAILABLE = [401, 403, 404, 409, 410, 422, 451];

/** null instead of Unavailable, for data that may legitimately be missing (deleted issues, disabled features). */
export const orNull = <T>(p: Promise<T>): Promise<T | null> => p.catch((e) => {
  if (e instanceof Unavailable) return null;
  throw e;
});

/**
 * Every page of a GET (following Link: rel="next"). Arrays are concatenated; `key` picks the array out of
 * wrapped responses ({total_count, variables: [...]}); anything else is returned as is.
 * With `cache` (the bucket), pages are fetched with If-None-Match: unchanged pages come back 304 and don't
 * count against GitHub's rate limit, which is what makes hourly metadata sweeps affordable.
 */
export async function ghAll(token: string, path: string, opts: { key?: string; accept?: string; cache?: R2Bucket; onePage?: boolean; perPage?: boolean } = {}): Promise<any> {
  const { key, accept, cache, onePage } = opts;
  let url: string | undefined = opts.perPage === false ? path : path + (path.includes('?') ? '&' : '?') + 'per_page=100';
  let out: any[] | undefined;
  while (url) {
    const cacheKey: string | undefined = cache && `cache/${hex(await crypto.subtle.digest('SHA-256', enc.encode(`${accept ?? ''} ${url}`)))}.json`;
    const cached: { etag: string; link: string | null; body: any } | undefined = cacheKey ? await (await cache!.get(cacheKey))?.json<{ etag: string; link: string | null; body: any }>() : undefined;
    const res = await gh(token, url, { accept, headers: cached ? { 'if-none-match': cached.etag } : {} });
    let data: any, link: string | null;
    if (res.status === 304 && cached) {
      ({ body: data, link } = cached);
    } else if (res.ok) {
      // Some webhook delivery IDs exceed Number.MAX_SAFE_INTEGER. Preserve their exact JSON digits.
      data = JSON.parse(await res.text(), (_key, value, context?: { source?: string }) =>
        typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value)
          ? (context?.source ?? (() => { throw new Error('JSON parser cannot preserve a large GitHub ID'); })()) : value);
      link = res.headers.get('link');
      const etag = res.headers.get('etag');
      if (cacheKey && etag) await cache!.put(cacheKey, JSON.stringify({ etag, link, body: data }));
    } else {
      const text = await res.text();
      if (!out && (UNAVAILABLE.includes(res.status) || (res.status === 405 && path.endsWith('/interaction-limits')) || (res.status === 400 && path.includes('/packages?')))) throw new Unavailable(res.status, `${path}: ${res.status} ${text.slice(0, 300)}`);
      throw new Error(`GitHub ${url}: ${res.status} ${text}`);
    }
    const items = Array.isArray(data) ? data : key ? data[key] : undefined;
    if (!items) return data;
    (out ??= []).push(...items);
    url = onePage ? undefined : link?.match(/<([^>]+)>;\s*rel="next"/)?.[1];
  }
  return out;
}

/** GraphQL data; Unavailable when the token may not see it (feature off, permission missing). */
export async function graphql(token: string, query: string, variables: Record<string, unknown>): Promise<any> {
  const res = await gh(token, '/graphql', { method: 'POST', body: JSON.stringify({ query, variables }) });
  if (!res.ok) throw new Error(`GitHub GraphQL: ${res.status} ${await res.text()}`);
  const { data, errors } = (await res.json()) as { data: any; errors?: { type?: string; message: string }[] };
  if (errors?.some((e) => e.type === 'RATE_LIMITED')) throw new RateLimited(60);
  if (errors?.length) {
    const message = [...new Set(errors.map((e) => e.message.replace(/The '\w+' field requires/, 'Fields require')))].join('; ').slice(0, 500);
    if (errors.every((e) => e.type === 'FORBIDDEN' || e.type === 'NOT_FOUND' || e.type === 'INSUFFICIENT_SCOPES')) throw new Unavailable(403, `GraphQL: ${message}`);
    throw new Error(`GitHub GraphQL: ${message}`);
  }
  return data;
}

// ---- GitHub App auth ----

const tokens = new Map<number, { token: string; exp: number }>();
export async function installationToken(env: Env, inst: number) {
  const hit = tokens.get(inst);
  if (hit && hit.exp - Date.now() > 15 * 60e3) return hit.token;
  const { token, expires_at } = await ghJson(await appJwt(env), `/app/installations/${inst}/access_tokens`, { method: 'POST' });
  tokens.set(inst, { token, exp: Date.parse(expires_at) });
  return token;
}

export async function appJwt(env: Env) {
  if (env.APP_PRIVATE_KEY.includes('BEGIN RSA')) throw new Error('APP_PRIVATE_KEY is PKCS#1; convert it with `openssl pkcs8 -topk8 -nocrypt` (see README)');
  const der = Uint8Array.from(atob(env.APP_PRIVATE_KEY.replace(/-----[^-]+-----|\s/g, '')), (c) => c.charCodeAt(0));
  const key = await crypto.subtle.importKey('pkcs8', der, { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['sign']);
  const now = Math.floor(Date.now() / 1000);
  const data = `${b64url(JSON.stringify({ alg: 'RS256', typ: 'JWT' }))}.${b64url(JSON.stringify({ iat: now - 60, exp: now + 540, iss: env.APP_ID }))}`;
  return `${data}.${b64url(await crypto.subtle.sign('RSASSA-PKCS1-v1_5', key, enc.encode(data)))}`;
}

/**
 * The account owner's GitHub App user token (gists, stars, followers, profile, keys, user projects: the
 * data installation tokens can't reach). Linked once with `npm run link-github`, which stores it in R2;
 * refreshed here. GitHub rotates the refresh token on every use, so the new pair is saved before use.
 */
export const USER_TOKEN_KEY = 'auth/github-user-token.json';
export type UserToken = { access_token: string; refresh_token?: string; expires_at: number | null };

export function userTokenRecord(data: { access_token: string; refresh_token?: string; expires_in?: number }): UserToken {
  return { access_token: data.access_token, refresh_token: data.refresh_token, expires_at: data.expires_in ? Date.now() + data.expires_in * 1000 : null };
}

export async function userToken(env: Env): Promise<string | null> {
  const stored = await (await env.BUCKET.get(USER_TOKEN_KEY))?.json<UserToken>();
  if (!stored) return null;
  if (stored.expires_at === null || stored.expires_at - Date.now() > 5 * 60e3) return stored.access_token;
  if (!env.APP_CLIENT_SECRET || !stored.refresh_token) throw new Error('the linked GitHub user token expired and cannot be refreshed: set APP_CLIENT_SECRET, or run `npm run link-github` again');
  const res = await fetch('https://github.com/login/oauth/access_token', {
    method: 'POST',
    headers: { accept: 'application/json', 'content-type': 'application/json', 'user-agent': 'gh-backup' },
    body: JSON.stringify({ client_id: env.APP_CLIENT_ID, client_secret: env.APP_CLIENT_SECRET, grant_type: 'refresh_token', refresh_token: stored.refresh_token }),
  });
  const data = (await res.json()) as any;
  if (!data.access_token) throw new Error(`refreshing the GitHub user token failed (${data.error_description ?? data.error}); run \`npm run link-github\` again`);
  await env.BUCKET.put(USER_TOKEN_KEY, JSON.stringify(userTokenRecord(data)));
  return data.access_token;
}

const b64url = (x: string | ArrayBuffer) =>
  btoa(typeof x === 'string' ? x : String.fromCharCode(...new Uint8Array(x))).replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
