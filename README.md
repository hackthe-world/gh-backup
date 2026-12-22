# gh-backup

Cloudflare Worker that backs up a GitHub account (every installation of its GitHub App: your user and your orgs) hourly and on every change (webhooks), into:

- **Artifacts namespace `gh-backup`**: repository, gist and wiki Git refs/history; issues, PRs, reviews, discussions, settings, account/org exports, downloaded files and LFS objects wherever supported. Exports have Git version history and checksum-verified read-back.
- **Private R2 `gh-backup`**: auth, cursors, leases, ETags, coverage, audit, indexes; immutable files above Artifacts' blob limit; existing snapshots retained during migration. No public bucket endpoint.

The nine repository collectors cover Git, LFS, issues/PR threads, discussions, releases, wiki, metadata/settings, Actions, and checks/statuses across reachable history. Organization and account collectors include profile/keys, teams/members, projects, gists, packages, and webhook deliveries where GitHub permits them. Coverage manifests record category-level results and limitations.

Repository mirrors use `gh-...` names derived from their source. Archive tags under `refs/tags/__gh_backup/` preserve prior Git tips, including imported R2 bundle history.

**Exports use native Git file trees**, with one `exports-...` repository per source scope (repository, account, organization, App, or shared-object partition). Files have ordinary paths such as `meta/repository.json`, `threads/...` and `checks/...`. A batch adds many files in one Git commit; later commits preserve unrelated paths. Per-scope leases serialize concurrent writers, and every pushed file is read back and SHA-256 checked. Export repositories rotate at650MBcumulative payload input, with prior repositories retained in `state/artifact-trees/<sha256(scope)>.json` archives.

Runtime index `state/artifact-objects/<sha256(original-path)>/main.json` records repository, commit and **path**. Imported historical versions that differ from the current native file are stored at `.versions/<path>/<sha256>.json`. An identical already-verified version is referenced directly by its existing immutable commit, avoiding duplicate uploads. Each original R2 historical object has a marker under `state/artifacts-export-migrated/<sha256(source-key)>.json`, which records its exact restore pointer. Older per-file `obj-...` repositories remain readable through their legacy pointers and `previousCopies`; they are not the layout used for new exports.

Artifacts documents a 32 MB maximum blob and 1 GB repository limit: https://developers.cloudflare.com/artifacts/platform/limits/. Unsupported payloads remain in private R2 with explicit reasons. Original Git histories rejected for oversized objects retain matching-refshash R2 bundles; they are not counted as successful Artifacts mirrors.


**Platform limits** (no API offers it, to anyone):
- Secret values (Actions, Dependabot, Codespaces, environments; webhook secrets are masked): only names and dates. Re-enter them when restoring.
- Logs and artifacts after their retention period (90 days by default), Actions cache contents, LFS objects GitHub no longer stores, webhook deliveries older than 3 days.
- Attachments in private repos are only downloadable through the short-lived signed URLs in the rendered body; ones that fail are listed in `coverage/.../threads.json` (`attachments.failed`).
- Maven, NuGet, RubyGems and the legacy Docker registry have no API listing their files: metadata only.
- Codespaces contents: the only export API pushes a codespace's uncommitted changes to a branch or fork (a write that changes your repositories), so it isn't run. Codespace metadata and devcontainer configs are stored.
- Copilot prompts/chats, the personal security log, sessions and billing: no API.
- Team discussions: GitHub sunset them in 2023 (they moved to organization discussions, which are backed up). The old endpoint is still asked per team; its answer is in `coverage/orgs/ORG.json`.
- Classic Projects: GitHub migrated them to Projects (v2) in August 2024 (backed up) and removed their REST API in April 2025.

**Needs a token the GitHub App can't provide**: GitHub Apps can't read Packages, and GitHub documents notifications as classic-PAT only. Set `CLASSIC_TOKEN` (classic PAT, scopes `read:packages`, `notifications`) for those; without it, coverage records GitHub's answer to the App token.

**Not collected (scope choices)**:
- Repositories and organizations the app isn't installed on (`installation-coverage` in `coverage/account.json` lists your orgs without it).
- Your issues, pull requests and comments in other people's repositories: only where the app is installed. (Search could list issues/PRs you opened elsewhere; no API lists your comments across repositories.)
- Exported attachment links retain their original GitHub URLs; a restore to another host must rewrite them to the downloaded files. Original URL metadata is kept in the export index.

**How fresh**: webhooks queue a sync of what changed as soon as GitHub delivers them (actual delay depends on the queue and on other jobs for the same repository); the hourly sweep re-checks everything (unchanged GitHub responses are free via ETags). Issue/PR/discussion/gist cursors start over weekly, which catches reaction-only changes (GitHub doesn't timestamp them). Jobs run one per repository+kind at a time (Durable Object lease), resume after rate limits and hand off to follow-up messages past 10 minutes.

**Checks backfill**: the first pass over a repository's history walks every commit (GraphQL, 100 per request) and fetches CI results only for commits that have any; it keeps 30% of the hourly REST quota for everything else and continues hourly until done (`coverage/.../checks.json`: `toWalk`, `toFetch`, `stoppedBy`). Unfinished checks are rechecked hourly for a day, daily for a month, then weekly; check_suite/check_run/status webhooks refresh single commits. Re-runs on old commits arrive by webhook.

**Renames/transfers/deletions**: detected by repository id; a new backup path starts with a pointer from the old one (`data/OLD/meta/renamed-to.json`). Deleted repositories, issues and branches stay in the backup; deletions are recorded. Artifacts writes check source ownership before using an existing repository.

Only POST /webhook is exposed. It verifies GitHub signatures.

## Local verification

Use Node 24, pnpm and Git. Run `pnpm install`, then `pnpm test` for credential-free tests of the collectors, export verification and cleanup safeguards. Run `pnpm run check` for type checks.

Run `PUBLIC_DRILL=1 node test.ts` to back up two public repositories into temporary storage, restore them, check their Git objects and compare branches, tags and pull request heads. This requires network access and no credentials. For additional GitHub API checks, run `node test.ts` with GitHub CLI signed in or GITHUB_TOKEN set.

## Setup

Use a dedicated Cloudflare account or isolated resources. Create a private R2 bucket, Artifacts namespace and queue matching the names in wrangler.jsonc. Change any conflicting names before deploying. Keep the bucket private. It holds credentials as well as backups. Leave the optional FORGE settings empty. Start with a disposable repository and verify a restore before relying on scheduled backups. Storage and compute charges may apply.


**GitHub App** (github.com/settings/apps/new; "Any account" if it will be installed on orgs):
- Webhook URL: `https://YOUR-WORKER/webhook`; secret: `openssl rand -hex 32`
- Enable Device Flow (for `pnpm run link-github`). Callback URL can be anything. Keep "Expire user authorization tokens" on.
- Permissions, all **Read-only**:
  - Repository: Actions, Administration, Checks, Code scanning alerts, Codespaces, Codespaces metadata, Codespaces secrets, Commit statuses, Contents, Custom properties, Dependabot alerts, Dependabot secrets, Deployments, Discussions, Environments, Issues, Metadata, Pages, Pull requests, Repository security advisories, Secret scanning alerts, Secrets, Variables, Webhooks
  - Organization: Administration, Blocking users, Custom organization roles, Custom properties, GitHub Copilot Business, Issue types, Members, Organization codespaces, Organization codespaces secrets, Personal access token requests / Personal access tokens, Projects, Secrets, Self-hosted runners, Variables, Webhooks
  - Account: Block another user, Codespaces user secrets, Email addresses, Followers, GPG keys, Gists, Git SSH keys, Interaction limits, Profile, SSH signing keys, Starring, Watching
- Subscribe to every event offered (at least: Push, Create, Delete, Issues, Issue comment, Sub issues, Pull request, Pull request review, Pull request review comment, Pull request review thread, Discussion, Discussion comment, Release, Gollum, Workflow run, Workflow job, Check run, Check suite, Status, Repository, Label, Milestone, Member, Public, Star, Watch, Fork, Branch protection rule, Repository ruleset, Deployment, Deployment status, Organization, Team, Membership, Projects v2, Projects v2 item, Package).
- Install it on your account → **All repositories**, then on each org → All repositories.

**Worker** (secrets via `wrangler secret put` or the dashboard):
```bash
pnpm install && pnpm exec wrangler login
openssl pkcs8 -topk8 -nocrypt -in app.private-key.pem | pnpm exec wrangler secret put APP_PRIVATE_KEY
pnpm exec wrangler secret put APP_CLIENT_SECRET   # app settings → Generate a new client secret (refreshes the account token)
pnpm exec wrangler secret put WEBHOOK_SECRET      # the value from above
pnpm exec wrangler secret put CLASSIC_TOKEN       # optional: GitHub classic PAT, scopes read:packages + notifications
# set APP_ID and APP_CLIENT_ID in wrangler.jsonc; keep the ARTIFACTS binding
pnpm exec wrangler deploy
pnpm run link-github                         # once: account-level data (gists, stars, keys, projects...)
```
Installing the app starts the first full backup; then it's hourly + per change. Big accounts take a few hours the first time (GitHub rate limits; jobs wait and resume on their own); the checks history of big repositories can take days (it yields 30% of the quota to everything else).

The Worker uses its direct ARTIFACTS binding. Cloudflare administration credentials are needed for restore; no public browsing UI is exposed. Temporary repository tokens are scoped, expire, and are revoked after use.

## Restore

For Git, retrieve `state/artifacts/OWNER/REPO.json` through authenticated Cloudflare R2 access to find the Artifacts repository. Mint a short-lived **read** token through Cloudflare Artifacts and clone its remote with `git clone --mirror`. Supply the token privately through a credential helper or environment-based Git config, never in the URL. Run `git -C restored.git fsck --full`. Restore prior tips from the `__gh_backup` tags. Git ref preservation does not restore GitHub settings, issues, files or LFS on its own.

For exports, hash the original path with SHA-256 and read `state/artifact-objects/<hash>/main.json`. Clone the named repository and extract `git show <commit>:<path>` using its recorded path. Earlier edits are native Git commits. Imported older versions have exact pointers in their source-object markers and may also appear under `.versions/`. Check the scope’s `state/artifact-trees/<sha256(scope)>.json` archives for earlier shards, plus `previousCopies` and `r2History` for retained legacy copies. Legacy indexes without a path use `content`. An index with `backend: r2` points to its immutable `objectKey` in the private bucket. File HTTP/custom metadata lives in the index. Restore LFS and attachment files separately, then import JSON into the target platform with link rewriting as needed. A one-command full-account recreation tool is not implemented.

Existing R2 bundle restore remains available during migration: download the desired `.bundle` under `repos/OWNER/REPO/`, run `git clone --mirror repo.bundle restored.git`, then `git -C restored.git fsck --full`.
