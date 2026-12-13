import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { expect, type APIRequestContext, type Page } from '@playwright/test';

// What the tests know of the stand: the hosts of web-proxy, the brand A of
// the realm and the way to its Redis and to the log of the proxy.

const port = process.env.WEB_PROXY_PORT ?? '8000';

export const brandA = `http://brand-a.localhost:${port}`;
export const backOffice = `http://bo.localhost:${port}`;

// The organization brand-a of the realm of the stand.
export const brandAID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';

// The header every page of the site and of the back-office sends (MEC-WEB).
export const pageHeader = { 'X-Pocketbook-Request': '1' };

const repoRoot = new URL('../../../', import.meta.url).pathname;

// A player of the test: its email and password.
export type Player = { email: string; password: string };

// signUp registers a new player of brand A through the proxy, as the form
// of the site does, by POST /signup.
export async function signUp(request: APIRequestContext): Promise<Player> {
  const player = { email: `e2e-${randomUUID()}@example.test`, password: `pw-${randomUUID()}` };
  const response = await request.post(`${brandA}/api/signup`, {
    headers: { 'Idempotency-Key': randomUUID() },
    data: { brand_id: brandAID, full_name: 'E2E Player', email: player.email, currency: 'USD', password: player.password },
  });
  expect(response.status(), await response.text()).toBe(201);
  return player;
}

// bearerOf signs the player in by POST /signin, the route of k6 and the
// tests, whose body carries the tokens.
export async function bearerOf(request: APIRequestContext, player: Player): Promise<string> {
  const response = await request.post(`${brandA}/api/signin`, { data: { brand_id: brandAID, ...player } });
  expect(response.status(), await response.text()).toBe(200);
  return (await response.json()).access_token as string;
}

// erase removes the player of the test from player-service and the realm.
export async function erase(request: APIRequestContext, player: Player): Promise<void> {
  const token = await bearerOf(request, player);
  const response = await request.delete(`${brandA}/api/me`, { headers: { Authorization: `Bearer ${token}` } });
  expect(response.status(), await response.text()).toBe(204);
}

// The answer of a fetch the page itself sends.
export type Fetched = { status: number; body: string };

// fetchFromPage sends a request from the page, with its origin and its
// cookies, as the script of the site would.
export async function fetchFromPage(page: Page, path: string, init: { method?: string; headers?: Record<string, string>; body?: unknown } = {}): Promise<Fetched> {
  return page.evaluate(
    async ({ path, init }) => {
      const response = await fetch(path, {
        method: init.method ?? 'GET',
        headers: { 'Content-Type': 'application/json', ...init.headers },
        body: init.body === undefined ? undefined : JSON.stringify(init.body),
        credentials: 'same-origin',
      });
      return { status: response.status, body: await response.text() };
    },
    { path, init },
  );
}

// openPage opens a page of brand A: no site runs yet, so the page is the
// catalog of BFF behind the proxy, a document of the origin of the brand.
export async function openPage(page: Page): Promise<void> {
  const response = await page.goto(`${brandA}/api/catalog/events`);
  expect(response?.status()).toBe(200);
}

// signInFromPage signs the player in from the page by POST /session.
export async function signInFromPage(page: Page, player: Player): Promise<Fetched> {
  return fetchFromPage(page, '/api/session', { method: 'POST', headers: pageHeader, body: { brand_id: brandAID, ...player } });
}

// compose runs docker compose on the stand and returns what it printed.
export function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', '--env-file', '.env', '--file', 'deploy/compose/compose.yaml', ...args], {
    cwd: repoRoot,
    encoding: 'utf8',
  });
}

// rateLimitKeys are the counters of the limit of an address in Redis, as
// the admin of the stand sees them; each lives two seconds.
export function rateLimitKeys(): string[] {
  const out = compose(
    'exec', '--no-TTY', 'redis', 'sh', '-c',
    'REDISCLI_AUTH="$ADMIN_REDIS_PASSWORD" redis-cli --no-auth-warning --user admin --scan --pattern "ratelimit:ip:*"',
  );
  return out.split('\n').filter((line) => line !== '');
}

// proxyLog is the access log of web-proxy so far.
export function proxyLog(): string {
  return compose('logs', '--no-color', '--no-log-prefix', 'web-proxy');
}

// clientInProxyLog is the address the proxy logged for the last request of
// the path on brand A: the first field of the line, $remote_addr
// (deploy/compose/web-proxy/nginx.conf). Empty when no line names the path.
export function clientInProxyLog(log: string, path: string): string {
  const host = new URL(brandA).hostname;
  const line = log.split('\n').findLast((l) => l.includes(` ${host}${path} `));
  return line?.split(' ')[0] ?? '';
}
