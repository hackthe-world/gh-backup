// Settings and everything else the API lists, for repositories, organizations and the account itself.
// Hourly, versioned export trees in Artifacts. Each endpoint is a resumable step whose outcome lands
// in coverage/<scope>.json; unchanged pages cost nothing (ETags, github.ts), unchanged files aren't rewritten.

import { forge, forgeName } from './forge.ts';
import { backupGit, putStream } from './git.ts';
import { appJwt, ghAll, graphql, orNull, Unavailable, userToken } from './github.ts';
import type { Env, Job } from './index.ts';
import { rest } from './sync.ts';
import { putJson, putState, runSteps, stateOf, type Step } from './store.ts';

const WEEK = 7 * 24 * 3600e3;
type Endpoint = [file: string, path: string, key?: string, accept?: string];

const REPO_META: Endpoint[] = [
  ['repository', ''], ['topics', '/topics'], ['languages', '/languages'], ['labels', '/labels'],
  ['milestones', '/milestones?state=all'], ['collaborators', '/collaborators?affiliation=all'], ['invitations', '/invitations'],
  ['teams', '/teams'], ['hooks', '/hooks'], ['keys', '/keys'], ['branches', '/branches'], ['tags', '/tags'],
  ['activity', '/activity'], ['rulesets', '/rulesets?includes_parents=true'], ['environments', '/environments', 'environments'],
  ['actions-workflows', '/actions/workflows', 'workflows'], ['actions-variables', '/actions/variables', 'variables'],
  ['actions-secrets', '/actions/secrets', 'secrets'], ['actions-permissions', '/actions/permissions'],
  ['actions-workflow-permissions', '/actions/permissions/workflow'], ['actions-access', '/actions/permissions/access'],
  ['actions-retention', '/actions/permissions/artifact-and-log-retention'], ['actions-oidc', '/actions/oidc/customization/sub'],
  ['actions-runners', '/actions/runners', 'runners'], ['actions-caches', '/actions/caches', 'actions_caches'],
  ['dependabot-secrets', '/dependabot/secrets', 'secrets'], ['codespaces-secrets', '/codespaces/secrets', 'secrets'],
  ['autolinks', '/autolinks'], ['pages', '/pages'], ['pages-builds', '/pages/builds'],
  ['deployments', '/deployments'], ['commit-comments', '/comments'], ['contributors', '/contributors?anon=1'],
  ['stargazers', '/stargazers', undefined, 'application/vnd.github.star+json'], ['subscribers', '/subscribers'], ['forks', '/forks'],
  ['traffic-views', '/traffic/views'], ['traffic-clones', '/traffic/clones'], ['traffic-paths', '/traffic/popular/paths'],
  ['traffic-referrers', '/traffic/popular/referrers'], ['dependabot-alerts', '/dependabot/alerts?state=auto_dismissed,dismissed,fixed,open'],
  ['code-scanning-alerts', '/code-scanning/alerts'], ['code-scanning-analyses', '/code-scanning/analyses'],
  ['code-scanning-default-setup', '/code-scanning/default-setup'], ['secret-scanning-alerts', '/secret-scanning/alerts'],
  ['security-advisories', '/security-advisories'], ['private-vulnerability-reporting', '/private-vulnerability-reporting'],
  ['custom-properties', '/properties/values'], ['interaction-limits', '/interaction-limits'], ['codeowners-errors', '/codeowners/errors'],
  ['license', '/license'], ['community-profile', '/community/profile'], ['dependency-graph-sbom', '/dependency-graph/sbom'],
  ['codespaces', '/codespaces', 'codespaces'], ['codespaces-devcontainers', '/codespaces/devcontainers', 'devcontainers'],
];

// Settings that only exist per item of a list above: [step, list file, item -> [file, path, key?][]].
type Detail = [step: string, from: string, each: (item: any) => [string, string, string?][]];
const e = encodeURIComponent;
const REPO_DETAILS: Detail[] = [
  ['ruleset-rules', 'rulesets', (r) => [[`rulesets/${r.id}`, `/rulesets/${r.id}`]]],
  ['branch-protection', 'branches', (b) => (b.protected ? [[`branch-protection/${b.name}`, `/branches/${e(b.name)}/protection`]] : [])],
  ['environment-settings', 'environments', (env) => [
    [`environments/${env.name}/branch-policies`, `/environments/${e(env.name)}/deployment-branch-policies`, 'branch_policies'],
    [`environments/${env.name}/protection-rules`, `/environments/${e(env.name)}/deployment_protection_rules`, 'custom_deployment_protection_rules'],
    [`environments/${env.name}/secrets`, `/environments/${e(env.name)}/secrets`, 'secrets'],
    [`environments/${env.name}/variables`, `/environments/${e(env.name)}/variables`, 'variables'],
  ]],
  ['deployment-statuses', 'deployments', (d) => [[`deployments/${d.id}/statuses`, `/deployments/${d.id}/statuses`]]],
  ['secret-scanning-locations', 'secret-scanning-alerts', (a) => [[`secret-scanning-alerts/${a.number}/locations`, `/secret-scanning/alerts/${a.number}/locations`]]],
];

/** A step that saves one endpoint (every page) as JSON. */
const save = (env: Env, token: string, key: string, path: string, list?: string, accept?: string): (() => Promise<unknown>) => async () => {
  let data;
  try { data = await ghAll(token, path, { key: list, accept, cache: env.BUCKET }); }
  catch (error) {
    // Some read APIs require a user who is an admin/collaborator, even when the App is installed.
    // Stay within the already-selected repository/org scope and try the user's existing authorization.
    if (!(error instanceof Unavailable) || error.status !== 403 || !error.message.includes('Resource not accessible by integration') || !/^\/(repos|orgs)\//.test(path)) throw error;
    const linked = await userToken(env);
    if (!linked || linked === token) throw error;
    data = await ghAll(linked, path, { key: list, accept, cache: env.BUCKET });
  }
  await putJson(env, key, data);
  return Array.isArray(data) ? data.length : true;
};

/** Steps for a list of endpoints and their per-item details, saved under `prefix`. */
function endpointSteps(env: Env, token: string, prefix: string, apiBase: string, endpoints: Endpoint[], details: Detail[]): Step[] {
  return [
    ...endpoints.map(([file, path, key, accept]): Step => [file, save(env, token, `${prefix}/${file}.json`, `${apiBase}${path}`, key, accept)]),
    ...details.map(([step, from, each]): Step => [step, async () => {
      const items = await (await env.BUCKET.get(`${prefix}/${from}.json`))?.json<any[]>();
      if (!Array.isArray(items)) throw new Unavailable(404, `no ${from} list to read`);
      let stored = 0;
      const unavailable: string[] = [];
      for (const item of items) {
        for (const [file, path, key] of each(item)) {
          try {
            await save(env, token, `${prefix}/${file}.json`, `${apiBase}${path}`, key)();
            stored++;
          } catch (err) {
            if (!(err instanceof Unavailable)) throw err;
            unavailable.push(err.message);
          }
        }
      }
      if (!stored && unavailable.length) throw new Unavailable(403, unavailable[0]);
      return unavailable.length ? { stored, unavailable } : stored;
    }]),
  ];
}

/**
 * Webhook deliveries GitHub still keeps (3 days): each request (headers, payload) and response, stored once
 * at <prefix>/<delivery id>.json, oldest first so an interrupted run leaves no gap.
 */
async function saveDeliveries(env: Env, token: () => Promise<string>, api: string, prefix: string) {
  const state = (await stateOf(env, `deliveries/${prefix}`)) ?? {};
  const list: any[] = await ghAll(await token(), `${api}/deliveries`);
  // Reset legacy rounded cursors so those deliveries are fetched again with their exact IDs.
  let last: number | string = state.version !== 2 ? 0 : state.last ?? 0, stored = 0;
  const expired: (number | string)[] = [];
  try {
    for (const d of list.filter((d) => BigInt(d.id) > BigInt(last)).sort((a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : 1)) {
      let full: any;
      try {
        // This detail endpoint rejects pagination parameters with HTTP 422.
        full = await ghAll(await token(), `${api}/deliveries/${d.id}`, { perPage: false });
      } catch (err) {
        if (!(err instanceof Unavailable) || ![404, 410].includes(err.status)) throw err;
      }
      if (full) await putJson(env, `${prefix}/${d.id}.json`, full), stored++;
      else expired.push(d.id);
      last = d.id;
    }
  } finally {
    await putState(env, `deliveries/${prefix}`, { last, version: 2 });
  }
  return { listed: list.length, stored, ...(expired.length && { expiredBeforeFetch: expired }) };
}

/** Deliveries of every hook in <prefix>/hooks.json (repository and organization webhooks). */
const hookDeliveries = (env: Env, token: string, prefix: string, apiBase: string): Step => ['hook-deliveries', async () => {
  const hooks = await (await env.BUCKET.get(`${prefix}/hooks.json`))?.json<any[]>();
  if (!Array.isArray(hooks)) throw new Unavailable(404, 'no hooks list to read');
  const out: Record<string, unknown> = {};
  for (const h of hooks) {
    out[h.id] = await saveDeliveries(env, async () => token, `${apiBase}/hooks/${h.id}`, `${prefix}/hook-deliveries/${h.id}`).catch((err) => {
      if (!(err instanceof Unavailable)) throw err;
      return { unavailable: err.message };
    });
  }
  return out;
}];

// What each scope has that nothing here collects, and why: written into its coverage manifest.
const SECRETS = 'GitHub returns only names and dates of Actions, Dependabot, Codespaces and environment secrets (and masks webhook secrets)';
const REPO_NOT_COLLECTED = {
  'secret values': SECRETS,
  'Actions cache contents': 'no download API; cache metadata is in actions-caches.json',
  'webhook deliveries older than 3 days': 'GitHub keeps deliveries for 3 days; hourly runs store each one while it exists',
  'Codespaces contents': "no read-only API: GitHub's only export pushes a codespace's uncommitted changes to a branch or fork (a write), so it isn't run; codespace metadata and devcontainer configs are stored",
  'attachment links in the forge mirror': 'mirrored bodies still link github.com; the files are in R2 data/<repo>/attachments/<id> (url in their metadata), a restore has to rewrite the links',
};

export async function syncMeta(env: Env, job: Job, repo: string, token: string) {
  const prefix = `data/${repo}/meta`;
  await runSteps(env, job, `repos/${repo}/meta`, [
    ...endpointSteps(env, token, prefix, `/repos/${repo}`, REPO_META, REPO_DETAILS),
    hookDeliveries(env, token, prefix, `/repos/${repo}`),
    ['forge-description', async () => {
      if (!env.FORGE_TOKEN) return 'FORGE_TOKEN not set';
      const info = await (await env.BUCKET.get(`${prefix}/repository.json`))?.json<any>();
      if (!info) return 'no repository info';
      const name = forgeName(repo);
      const mirror = await forge(env).ensure(name, `https://github.com/${repo}`, info.default_branch);
      const description = (info.description ?? '').slice(0, 350);
      if (mirror.description !== description) await forge(env).patch(name, { description });
      return true;
    }],
  ], REPO_NOT_COLLECTED);
}

// ---- organization-level data (installation token) ----

const ORG_META: Endpoint[] = [
  ['organization', ''], ['members', '/members'], ['admins', '/members?role=admin'], ['outside-collaborators', '/outside_collaborators'],
  ['invitations', '/invitations'], ['failed-invitations', '/failed_invitations'], ['teams', '/teams'], ['hooks', '/hooks'],
  ['rulesets', '/rulesets'], ['repos', '/repos?type=all'],
  ['actions-permissions', '/actions/permissions'], ['actions-variables', '/actions/variables', 'variables'],
  ['actions-secrets', '/actions/secrets', 'secrets'], ['actions-runners', '/actions/runners', 'runners'],
  ['actions-runner-groups', '/actions/runner-groups', 'runner_groups'], ['dependabot-secrets', '/dependabot/secrets', 'secrets'],
  ['codespaces-secrets', '/codespaces/secrets', 'secrets'], ['custom-properties', '/properties/schema'],
  ['custom-property-values', '/properties/values'], ['blocks', '/blocks'], ['installations', '/installations', 'installations'],
  ['interaction-limits', '/interaction-limits'], ['organization-roles', '/organization-roles', 'roles'],
  ['security-managers', '/security-managers'], ['issue-types', '/issue-types'],
  ['personal-access-tokens', '/personal-access-tokens'], ['personal-access-token-requests', '/personal-access-token-requests'],
  ['audit-log', '/audit-log'], // GitHub Enterprise Cloud only
  ['codespaces', '/codespaces', 'codespaces'], ['copilot-billing', '/copilot/billing'], ['copilot-seats', '/copilot/billing/seats', 'seats'],
];
const secretRepos = (scope: string) => (s: any): [string, string, string?][] =>
  s.visibility === 'selected' ? [[`${scope}/${s.name}/repositories`, `/${scope}/${e(s.name)}/repositories`, 'repositories']] : [];
const ORG_DETAILS: Detail[] = [
  ['team-details', 'teams', (t) => [[`teams/${t.slug}/team`, `/teams/${t.slug}`], [`teams/${t.slug}/members`, `/teams/${t.slug}/members`],
    [`teams/${t.slug}/repos`, `/teams/${t.slug}/repos`], [`teams/${t.slug}/invitations`, `/teams/${t.slug}/invitations`], [`teams/${t.slug}/teams`, `/teams/${t.slug}/teams`],
    // Team discussions were sunset in 2023; GitHub's answer for each team is recorded in coverage.
    [`teams/${t.slug}/discussions`, `/teams/${t.slug}/discussions`]]],
  ['ruleset-rules', 'rulesets', (r) => [[`rulesets/${r.id}`, `/rulesets/${r.id}`]]],
  ['member-roles', 'members', (m) => [[`memberships/${m.login}`, `/memberships/${m.login}`]]],
  ['actions-secret-repositories', 'actions-secrets', secretRepos('actions/secrets')],
  ['actions-variable-repositories', 'actions-variables', (v) => (v.visibility === 'selected' ? [[`actions/variables/${v.name}/repositories`, `/actions/variables/${e(v.name)}/repositories`, 'repositories']] : [])],
  ['dependabot-secret-repositories', 'dependabot-secrets', secretRepos('dependabot/secrets')],
  ['codespaces-secret-repositories', 'codespaces-secrets', secretRepos('codespaces/secrets')],
];

const CLASSIC_PROJECTS = 'GitHub migrated classic projects to Projects (v2) in August 2024 (those are stored under projects/) and removed their REST API in April 2025';
const ORG_NOT_COLLECTED = {
  'secret values': SECRETS,
  'team discussions': 'sunset by GitHub in 2023 (moved to organization discussions, which are backed up with their repository); the old endpoint is still asked per team, see steps.team-details',
  'Copilot prompts, chats and usage details': 'no API; seat assignments and billing settings are stored when the app has Copilot read access',
  'classic Projects': CLASSIC_PROJECTS,
  'webhook deliveries older than 3 days': 'GitHub keeps deliveries for 3 days',
};

export async function syncOrg(env: Env, job: Job & { org: string }, token: string) {
  const { org } = job;
  await runSteps(env, job, `orgs/${org}`, [
    ...endpointSteps(env, token, `orgs/${org}`, `/orgs/${org}`, ORG_META, ORG_DETAILS),
    ['team-discussion-comments', async () => {
      let n = 0;
      for (const t of (await (await env.BUCKET.get(`orgs/${org}/teams.json`))?.json<any[]>()) ?? []) {
        const discussions = await (await env.BUCKET.get(`orgs/${org}/teams/${t.slug}/discussions.json`))?.json<any[]>();
        for (const d of discussions ?? []) n += Number(await save(env, token, `orgs/${org}/teams/${t.slug}/discussions/${d.number}/comments.json`, `/orgs/${org}/teams/${t.slug}/discussions/${d.number}/comments`)());
      }
      return n;
    }],
    hookDeliveries(env, token, `orgs/${org}`, `/orgs/${org}`),
    ['projects', () => putProjects(env, `orgs/${org}`, token, 'organization', org)],
    ['packages', () => savePackages(env, `orgs/${org}`, env.CLASSIC_TOKEN || token, `/orgs/${org}`)],
  ], ORG_NOT_COLLECTED);
}

// ---- the account itself (linked user token): profile, keys, stars, follows, gists, projects ----

const ACCOUNT_META: Endpoint[] = [
  ['user', '/user'], ['emails', '/user/emails'], ['ssh-keys', '/user/keys'], ['gpg-keys', '/user/gpg_keys'],
  ['ssh-signing-keys', '/user/ssh_signing_keys'], ['social-accounts', '/user/social_accounts'],
  ['followers', '/user/followers'], ['following', '/user/following'], ['blocks', '/user/blocks'],
  ['starred', '/user/starred', undefined, 'application/vnd.github.star+json'], ['watching', '/user/subscriptions'],
  ['orgs', '/user/orgs'], ['org-memberships', '/user/memberships/orgs'], ['teams', '/user/teams'],
  ['repos', '/user/repos?affiliation=owner,collaborator,organization_member'], ['repository-invitations', '/user/repository_invitations'],
  ['interaction-limits', '/user/interaction-limits'], ['installations', '/user/installations', 'installations'],
  ['codespaces', '/user/codespaces', 'codespaces'], ['codespaces-secrets', '/user/codespaces/secrets', 'secrets'],
  ['migrations', '/user/migrations'], ['starred-gists', '/gists/starred'],
];

const ACCOUNT_NOT_COLLECTED = {
  'repositories and organizations the app is not installed on': 'only installations are backed up; steps.installation-coverage lists your organizations without it',
  "your issues, pull requests and comments in other people's repositories": 'backed up only where the app is installed; not searched for elsewhere (GitHub search could list issues and pull requests you opened, but no API lists your comments across repositories)',
  'Copilot chats and settings': 'no API',
  'security log, sessions, billing': 'no API for personal accounts (web export only)',
  'classic Projects': CLASSIC_PROJECTS,
  'secret values': SECRETS,
};

export async function syncAccount(env: Env, job: Job) {
  const token = await userToken(env);
  const steps: Step[] = [['app-webhook-deliveries', () => {
    if (!env.APP_ID || !env.APP_PRIVATE_KEY) throw new Unavailable(404, 'GitHub App not configured');
    return saveDeliveries(env, () => appJwt(env), '/app/hook', 'app/hook-deliveries');
  }]];
  if (!token) {
    steps.push(['linked-account', () => { throw new Unavailable(401, 'no linked GitHub user token yet (npm run link-github): account-level data skipped'); }]);
  } else {
    steps.push(
      ['gists', () => saveGists(env, token)],
      ...endpointSteps(env, token, 'account', '', ACCOUNT_META, []),
      ['profile-extras', () => saveProfileExtras(env, token)],
      ['notifications', () => saveNotifications(env, token)],
      ['projects', () => putProjects(env, 'account', token, 'viewer')],
      ['packages', () => savePackages(env, 'account', env.CLASSIC_TOKEN || token, '/user')],
      ['installation-coverage', () => installationCoverage(env)],
    );
  }
  await runSteps(env, job, 'account', steps, ACCOUNT_NOT_COLLECTED);
}

// Account data only GraphQL has. Each part on its own, so a missing permission only costs that part.
// ponytail: first 100 of each, with totalCount stored so a cut-off shows; page them if anyone gets near it.
const PROFILE_EXTRAS: Record<string, string> = {
  status: 'status { emoji message indicatesLimitedAvailability expiresAt createdAt updatedAt }',
  pinnedItems: 'pinnedItems(first: 6) { nodes { __typename ... on Repository { nameWithOwner } ... on Gist { name } } }',
  lists: 'lists(first: 100) { totalCount nodes { name slug description isPrivate createdAt updatedAt items(first: 100) { totalCount nodes { ... on Repository { nameWithOwner } } } } }',
  savedReplies: 'savedReplies(first: 100) { totalCount nodes { title body } }',
  sponsorshipsAsSponsor: 'sponsorshipsAsSponsor(first: 100) { totalCount nodes { createdAt privacyLevel isOneTimePayment tier { name monthlyPriceInDollars } sponsorable { ... on User { login } ... on Organization { login } } } }',
  sponsorshipsAsMaintainer: 'sponsorshipsAsMaintainer(first: 100) { totalCount nodes { createdAt privacyLevel isOneTimePayment tier { name monthlyPriceInDollars } sponsorEntity { ... on User { login } ... on Organization { login } } } }',
};
async function saveProfileExtras(env: Env, token: string) {
  const out: Record<string, unknown> = {};
  const unavailable: Record<string, string> = {};
  for (const [field, selection] of Object.entries(PROFILE_EXTRAS)) {
    try {
      out[field] = (await graphql(token, `query { viewer { ${selection} } }`, {})).viewer[field];
    } catch (err) {
      if (!(err instanceof Unavailable)) throw err;
      unavailable[field] = err.message;
    }
  }
  await putJson(env, 'account/profile-extras.json', out);
  return Object.keys(unavailable).length ? { stored: Object.keys(out), unavailable } : Object.keys(out);
}

// GitHub documents /notifications as classic-PAT only. The App's user token is tried when CLASSIC_TOKEN
// isn't set, so coverage records GitHub's actual answer.
async function saveNotifications(env: Env, token: string) {
  const state = (await stateOf(env, 'account/notifications')) ?? {};
  const startedAt = new Date(Date.now() - 2000).toISOString();
  const threads: any[] = await ghAll(env.CLASSIC_TOKEN || token, `/notifications?all=true${state.since ? `&since=${state.since}` : ''}`).catch((err) => {
    if (err instanceof Unavailable && !env.CLASSIC_TOKEN) throw new Unavailable(err.status, `${err.message} (GitHub documents notifications as classic-PAT only: set CLASSIC_TOKEN with the notifications scope)`);
    throw err;
  });
  for (const t of threads) await putJson(env, `account/notifications/${t.id}.json`, t);
  await putState(env, 'account/notifications', { since: startedAt });
  return threads.length;
}

// Gists are git repositories: changed ones hourly, all of them weekly (comments don't change updated_at).
async function saveGists(env: Env, token: string) {
  const state = (await stateOf(env, 'account/gists')) ?? {};
  const full = !state.fullAt || Date.now() - state.fullAt > WEEK || (!!env.ARTIFACTS && !state.artifactsSeeded);
  const startedAt = new Date(Date.now() - 2000).toISOString();
  const gists: any[] = await ghAll(token, `/gists${!full && state.since ? `?since=${state.since}` : ''}`);
  for (const g of gists) {
    await putJson(env, `account/gists/${g.id}.json`, { gist: g, comments: (await orNull(ghAll(token, `/gists/${g.id}/comments`))) ?? [] });
    await backupGit(env, `gists/${g.id}`, `https://gist.github.com/${g.id}.git`, `x-access-token:${token}`, { name: `gist.${g.id}`, source: g.html_url }, true);
  }
  await putState(env, 'account/gists', { since: startedAt, fullAt: full ? Date.now() : state.fullAt, artifactsSeeded: !!env.ARTIFACTS });
  return gists.length;
}

/** Organizations you belong to that no installation of the app covers: their repositories aren't backed up. */
async function installationCoverage(env: Env) {
  const covered = new Map<string, number>();
  for (let cursor: string | undefined, page; (page = await env.BUCKET.list({ prefix: 'state/installations/', cursor })); cursor = page.cursor) {
    for (const o of page.objects) {
      const i = await (await env.BUCKET.get(o.key))?.json<{ account?: string; repos: string[] }>();
      if (i?.account) covered.set(i.account.toLowerCase(), i.repos.length);
    }
    if (!page.truncated) break;
  }
  const orgs = (await (await env.BUCKET.get('account/orgs.json'))?.json<any[]>()) ?? [];
  const user = await (await env.BUCKET.get('account/user.json'))?.json<any>();
  const accounts = [user?.login, ...orgs.map((o) => o.login)].filter(Boolean);
  return { installedOn: Object.fromEntries(covered), notInstalledOn: accounts.filter((a) => !covered.has(a.toLowerCase())) };
}

// ---- Projects (v2): GraphQL only ----

const FIELD = 'field { ... on ProjectV2FieldCommon { name } }';
const PROJECT_ITEMS = `query($id: ID!, $after: String) { node(id: $id) { ... on ProjectV2 { items(first: 50, after: $after) { pageInfo { hasNextPage endCursor } nodes {
  id type isArchived createdAt updatedAt creator { login }
  content { __typename
    ... on Issue { number url title repository { nameWithOwner } }
    ... on PullRequest { number url title repository { nameWithOwner } }
    ... on DraftIssue { title body createdAt updatedAt creator { login } assignees(first: 100) { nodes { login } } } }
  fieldValues(first: 50) { nodes { __typename
    ... on ProjectV2ItemFieldTextValue { text ${FIELD} }
    ... on ProjectV2ItemFieldNumberValue { number ${FIELD} }
    ... on ProjectV2ItemFieldDateValue { date ${FIELD} }
    ... on ProjectV2ItemFieldSingleSelectValue { name optionId ${FIELD} }
    ... on ProjectV2ItemFieldIterationValue { title startDate duration iterationId ${FIELD} }
    ... on ProjectV2ItemFieldLabelValue { labels(first: 100) { nodes { name } } ${FIELD} }
    ... on ProjectV2ItemFieldUserValue { users(first: 100) { nodes { login } } ${FIELD} }
    ... on ProjectV2ItemFieldMilestoneValue { milestone { title number } ${FIELD} }
    ... on ProjectV2ItemFieldRepositoryValue { repository { nameWithOwner } ${FIELD} }
    ... on ProjectV2ItemFieldPullRequestValue { pullRequests(first: 100) { nodes { number repository { nameWithOwner } } } ${FIELD} }
    ... on ProjectV2ItemFieldReviewerValue { reviewers(first: 100) { nodes { ... on User { login } ... on Team { slug } } } ${FIELD} } } } } } } } }`;
const PROJECT_VIEWS = `query($id: ID!, $after: String) { node(id: $id) { ... on ProjectV2 { views(first: 50, after: $after) { pageInfo { hasNextPage endCursor } nodes {
  id number name layout filter createdAt updatedAt
  fields(first: 50) { nodes { ... on ProjectV2FieldCommon { name } } }
  sortByFields(first: 50) { nodes { direction ${FIELD} } }
  groupByFields(first: 50) { nodes { ... on ProjectV2FieldCommon { name } } }
  verticalGroupByFields(first: 50) { nodes { ... on ProjectV2FieldCommon { name } } } } } } } }`;
const PROJECT_UPDATES = `query($id: ID!, $after: String) { node(id: $id) { ... on ProjectV2 { statusUpdates(first: 50, after: $after) { pageInfo { hasNextPage endCursor } nodes {
  id body status startDate targetDate createdAt updatedAt creator { login } } } } } }`;
const START = { nodes: [], pageInfo: { hasNextPage: true, endCursor: null } };

// Fields: a project has at most 50, so first: 50 is all of them.
async function putProjects(env: Env, prefix: string, token: string, owner: 'viewer' | 'organization', login?: string) {
  const root = owner === 'viewer' ? 'viewer' : 'organization(login: $login)';
  const variables = owner === 'viewer' ? '$after: String' : '$login: String!, $after: String';
  const query = `query(${variables}) { ${root} { projectsV2(first: 20, after: $after) { pageInfo { hasNextPage endCursor } nodes {
    id number title shortDescription readme public closed template url createdAt updatedAt creator { login }
    repositories(first: 100) { nodes { nameWithOwner } } teams(first: 100) { nodes { slug } }
    fields(first: 50) { nodes { __typename ... on ProjectV2FieldCommon { id name dataType }
      ... on ProjectV2SingleSelectField { options { id name color description } }
      ... on ProjectV2IterationField { configuration { duration startDay iterations { id title startDate duration } completedIterations { id title startDate duration } } } } } } } } }`;
  let count = 0;
  for (let after: string | null = null; ; ) {
    const data = await graphql(token, query, owner === 'viewer' ? { after } : { login, after });
    const conn = data?.[owner]?.projectsV2;
    if (!conn) throw new Unavailable(404, `no ${owner} projects visible`);
    for (const p of conn.nodes) {
      const items = await rest(token, PROJECT_ITEMS, p.id, START, (n) => n.items);
      const views = await rest(token, PROJECT_VIEWS, p.id, START, (n) => n.views);
      const statusUpdates = await rest(token, PROJECT_UPDATES, p.id, START, (n) => n.statusUpdates);
      await putJson(env, `${prefix}/projects/${p.number}.json`, { ...p, items, views, statusUpdates });
      count++;
    }
    if (!conn.pageInfo.hasNextPage) return count;
    after = conn.pageInfo.endCursor;
  }
}

// ---- GitHub Packages: metadata for every registry, contents for container images and npm ----

const PACKAGE_TYPES = ['container', 'npm', 'maven', 'rubygems', 'nuget', 'docker'];

/** GitHub Apps can't read packages: this needs CLASSIC_TOKEN (classic PAT with read:packages) to work. */
async function savePackages(env: Env, prefix: string, token: string, apiBase: string) {
  const out: Record<string, unknown> = {};
  for (const type of PACKAGE_TYPES) {
    const list: any[] = await ghAll(token, `${apiBase}/packages?package_type=${type}`, { cache: env.BUCKET });
    await putJson(env, `${prefix}/packages/${type}.json`, list);
    for (const p of list) {
      const path = `${apiBase}/packages/${type}/${e(p.name)}/versions`;
      const versions: any[] = [...await ghAll(token, `${path}?state=active`, { cache: env.BUCKET }), ...((await orNull(ghAll(token, `${path}?state=deleted`))) ?? [])];
      await putJson(env, `${prefix}/packages/${type}/${p.name}/versions.json`, versions);
      out[`${type}/${p.name}`] = type === 'container' ? await saveImage(env, p, versions)
        : type === 'npm' ? await saveNpm(env, prefix, p)
        : 'metadata only: GitHub has no API that lists this registry\'s files';
    }
  }
  return out;
}

const MANIFESTS = 'application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json';

/** Every manifest and blob of every version (by digest) from ghcr.io: packages/container/... */
async function saveImage(env: Env, p: any, versions: any[]) {
  const image = `${p.owner.login}/${p.name}`.toLowerCase();
  const auth = env.CLASSIC_TOKEN ? { authorization: 'Basic ' + btoa(`x:${env.CLASSIC_TOKEN}`) } : undefined;
  const grant = await fetch(`https://ghcr.io/token?service=ghcr.io&scope=repository:${image}:pull`, { headers: auth });
  if (!grant.ok) return `unavailable: ghcr.io token ${grant.status} (private images need CLASSIC_TOKEN)`;
  const headers = { authorization: `Bearer ${(await grant.json<any>()).token}` };
  let blobs = 0;
  const manifest = async (digest: string): Promise<void> => {
    const key = `packages/container/${image}/manifests/${digest}`;
    let body = await (await env.BUCKET.get(key))?.text();
    if (!body) {
      const res = await fetch(`https://ghcr.io/v2/${image}/manifests/${digest}`, { headers: { ...headers, accept: MANIFESTS } });
      if (!res.ok) throw new Error(`ghcr.io ${image}@${digest}: ${res.status}`);
      body = await res.text();
      await env.BUCKET.put(key, body, { httpMetadata: { contentType: res.headers.get('content-type') ?? undefined } });
    }
    const m = JSON.parse(body);
    for (const child of m.manifests ?? []) await manifest(child.digest);
    for (const b of [m.config, ...(m.layers ?? [])].filter(Boolean)) {
      const blobKey = `packages/container/blobs/${b.digest}`;
      if (await env.BUCKET.head(blobKey)) continue;
      let res = await fetch(`https://ghcr.io/v2/${image}/blobs/${b.digest}`, { headers, redirect: 'manual' });
      if (res.status >= 300 && res.status < 400) res = await fetch(res.headers.get('location')!);
      if (!res.ok || !res.body) throw new Error(`ghcr.io ${image} blob ${b.digest}: ${res.status}`);
      await putStream(env.BUCKET, blobKey, res.body);
      blobs++;
    }
  };
  for (const v of versions) if (/^sha256:/.test(v.name)) await manifest(v.name);
  return `${versions.length} versions, ${blobs} new blobs`;
}

/** Package document and every tarball from npm.pkg.github.com. */
async function saveNpm(env: Env, prefix: string, p: any) {
  if (!env.CLASSIC_TOKEN) return 'contents need CLASSIC_TOKEN';
  const headers = { authorization: `Bearer ${env.CLASSIC_TOKEN}` };
  const res = await fetch(`https://npm.pkg.github.com/@${p.owner.login.toLowerCase()}%2f${p.name}`, { headers: { ...headers, accept: 'application/json' } });
  if (!res.ok) return `unavailable: npm.pkg.github.com ${res.status}`;
  const doc = await res.json<any>();
  await putJson(env, `${prefix}/packages/npm/${p.name}/package.json`, doc);
  let files = 0;
  for (const v of Object.values<any>(doc.versions ?? {})) {
    const url: string = v.dist?.tarball;
    const key = `packages/npm/${p.owner.login}/${p.name}/${url?.split('/').pop()}`;
    if (!url || (await env.BUCKET.head(key))) continue;
    let file = await fetch(url, { headers, redirect: 'manual' });
    if (file.status >= 300 && file.status < 400) file = await fetch(file.headers.get('location')!);
    if (!file.ok || !file.body) throw new Error(`npm ${p.name}: ${url}: ${file.status}`);
    await putStream(env.BUCKET, key, file.body);
    files++;
  }
  return `${Object.keys(doc.versions ?? {}).length} versions, ${files} new tarballs`;
}
