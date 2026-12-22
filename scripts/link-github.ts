// One-time: link your GitHub account so the backup also covers what only a user token can read
// (gists, stars, follows, profile, keys, user projects). Runs GitHub's device flow for the backup's
// GitHub App and stores the token in the private R2 bucket; the Worker refreshes it from there.
// Usage: pnpm run link-github   (needs APP_CLIENT_ID in wrangler.jsonc and `wrangler login`)
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { USER_TOKEN_KEY, userTokenRecord } from '../src/github.ts';

const config = readFileSync(new URL('../wrangler.jsonc', import.meta.url), 'utf8');
const clientId = config.match(/"APP_CLIENT_ID":\s*"([^"]+)"/)?.[1];
const bucket = config.match(/"bucket_name":\s*"([^"]+)"/)![1];
if (!clientId) throw new Error('Set APP_CLIENT_ID (from the GitHub App settings page) in wrangler.jsonc first');

const post = async (url: string, body: object): Promise<any> =>
  (await fetch(url, { method: 'POST', headers: { accept: 'application/json', 'content-type': 'application/json' }, body: JSON.stringify(body) })).json();

const code = await post('https://github.com/login/device/code', { client_id: clientId });
if (!code.device_code) throw new Error(`GitHub: ${code.error_description ?? code.error} (is "Enable Device Flow" on in the app settings?)`);
console.log(`Open ${code.verification_uri} and enter ${code.user_code}`);

for (let interval = code.interval ?? 5; ; ) {
  await new Promise((r) => setTimeout(r, interval * 1000));
  const t = await post('https://github.com/login/oauth/access_token', { client_id: clientId, device_code: code.device_code, grant_type: 'urn:ietf:params:oauth:grant-type:device_code' });
  if (t.error === 'authorization_pending') continue;
  if (t.error === 'slow_down') { interval += 5; continue; }
  if (!t.access_token) throw new Error(`GitHub: ${t.error_description ?? t.error}`);

  const dir = mkdtempSync(join(tmpdir(), 'gh-backup-'));
  const file = join(dir, 'token.json');
  writeFileSync(file, JSON.stringify(userTokenRecord(t)), { mode: 0o600 });
  try {
    execFileSync('pnpm', ['exec', 'wrangler', 'r2', 'object', 'put', `${bucket}/${USER_TOKEN_KEY}`, '--remote', '--file', file, '--content-type', 'application/json'], { stdio: 'inherit' });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
  console.log('Linked. The next hourly run backs up your account.');
  break;
}
