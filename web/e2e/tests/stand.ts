import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { expect, type APIRequestContext, type APIResponse, type Page } from '@playwright/test';

// What the tests know of the stand: the hosts of web-proxy, the brand A of
// the realm and the way to its Redis and to the log of the proxy.

const port = process.env.WEB_PROXY_PORT ?? '8000';

export const brandA = `http://brand-a.localhost:${port}`;
export const backOffice = `http://bo.localhost:${port}`;

// The stand realm's organizations brand-a and brand-b.
export const brandAID = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
export const brandBID = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';

// The header every page of the site and of the back-office sends (MEC-WEB).
export const pageHeader = { 'X-Pocketbook-Request': '1' };

const repoRoot = new URL('../../../', import.meta.url).pathname;

// A player of the test: its email and password, and once signed up through
// the API its brand and id.
export type Player = { email: string; password: string; brandId?: string; id?: string };

// The repeats of a client after BFF answered 503, as the harness of the load
// repeats them (sendRetried of load/soak/player.go): retryTries tries in
// all, the first repeat after retryFirst milliseconds and every next one
// after twice as long, so the pauses are 250, 500, 1000 and 2000 ms. Every
// 503 of BFF asks for a repeat — a sign-up whose login the realm did not
// make in time (SIGNUP_NOT_FINISHED), a realm that did not answer a sign-in
// (UNAVAILABLE), an erasure whose login is still there (ACCOUNT_NOT_REMOVED)
// — and on a cold Keycloak in CI the first of them is the usual answer
// (MEC-BFF-REST, DEC-100142).
const retryTries = 5;
const retryFirst = 250;

// retried sends the request again while BFF answers 503, or 429 — a
// player past its limit of this second, served in the next —, retryTries
// at the most, and gives back the last answer. Every try is the same request,
// with the Idempotency-Key of a sign-up among its headers: the repeat
// finishes what the first try started.
async function retried<T>(send: () => Promise<T>, statusOf: (answer: T) => number): Promise<T> {
  let wait = retryFirst;
  for (let tries = 1; ; tries++) {
    const answer = await send();
    if ((statusOf(answer) !== 503 && statusOf(answer) !== 429) || tries === retryTries) {
      return answer;
    }
    await new Promise((resume) => setTimeout(resume, wait));
    wait *= 2;
  }
}

// sendRetried is retried for a request of the client of the test.
function sendRetried(send: () => Promise<APIResponse>): Promise<APIResponse> {
  return retried(send, (answer) => answer.status());
}

// signUp registers a new player through the proxy, as the form of the site
// does, by POST /signup: of brand A unless another brand is named.
export async function signUp(request: APIRequestContext, options: { brandId?: string; fullName?: string; email?: string } = {}): Promise<Player> {
  const brandId = options.brandId ?? brandAID;
  const player = { email: options.email ?? `e2e-${randomUUID()}@example.test`, password: `pw-${randomUUID()}`, brandId };
  // The key and the body of every try are the same, the password among
  // them: a repeat finds the registration the first try started and gives
  // its login the password of the repeat.
  const headers = { 'Idempotency-Key': randomUUID() };
  const data = { brand_id: brandId, full_name: options.fullName ?? 'E2E Player', email: player.email, currency: 'USD', password: player.password };
  const response = await sendRetried(() => request.post(`${brandA}/api/signup`, { headers, data }));
  expect(response.status(), await response.text()).toBe(201);
  return { ...player, id: (await response.json()).profile.player_id as string };
}

// bearerOf signs the player in by POST /signin, the route of k6 and the
// tests, whose body carries the tokens.
export async function bearerOf(request: APIRequestContext, player: Player): Promise<string> {
  const data = { brand_id: player.brandId ?? brandAID, email: player.email, password: player.password };
  const response = await sendRetried(() => request.post(`${brandA}/api/signin`, { data }));
  expect(response.status(), await response.text()).toBe(200);
  return (await response.json()).access_token as string;
}

// erase removes the player of the test from player-service and the realm.
export async function erase(request: APIRequestContext, player: Player): Promise<void> {
  const token = await bearerOf(request, player);
  const response = await sendRetried(() => request.delete(`${brandA}/api/me`, { headers: { Authorization: `Bearer ${token}` } }));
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

// readFromPage reads JSON from BFF as a page script would, and again on 503
// or 429: the back-office tests share a few staff users, and so their
// request limits.
export async function readFromPage<T>(page: Page, path: string, init: { method?: string; headers?: Record<string, string>; body?: unknown } = {}): Promise<T> {
  const answer = await retried(() => fetchFromPage(page, path, init), (fetched) => fetched.status);
  expect(answer.status, `${path}: ${answer.body}`).toBe(200);
  return JSON.parse(answer.body) as T;
}

// openPage opens a page of brand A: no site runs yet, so the page is the
// catalog of BFF behind the proxy, a document of the origin of the brand.
export async function openPage(page: Page): Promise<void> {
  const response = await page.goto(`${brandA}/api/catalog/events`);
  expect(response?.status()).toBe(200);
}

// signInFromPage signs the player in from the page by POST /session, which
// takes the same steps as POST /signin and is refused the same way: a realm
// that did not answer is 503, which the page repeats.
export async function signInFromPage(page: Page, player: Player): Promise<Fetched> {
  const body = { brand_id: player.brandId ?? brandAID, email: player.email, password: player.password };
  return retried(
    () => fetchFromPage(page, '/api/session', { method: 'POST', headers: pageHeader, body }),
    (answer) => answer.status,
  );
}

// compose runs docker compose on the stand and returns what it printed.
export function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', '--env-file', '.env', '--file', 'deploy/compose/compose.yaml', ...args], {
    cwd: repoRoot,
    encoding: 'utf8',
    // The log of the proxy of a stand that served load runs is long.
    maxBuffer: 256 * 1024 * 1024,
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
  // The tests of a run read their own requests: the last half hour.
  return compose('logs', '--no-color', '--no-log-prefix', '--since', '30m', 'web-proxy');
}

// clientInProxyLog is the address the proxy logged for the last request of
// the path on brand A: the first field of the line, $remote_addr
// (deploy/compose/web-proxy/nginx.conf). Empty when no line names the path.
export function clientInProxyLog(log: string, path: string): string {
  const host = new URL(brandA).hostname;
  const line = log.split('\n').findLast((l) => l.includes(` ${host}${path} `));
  return line?.split(' ')[0] ?? '';
}

// The second brand of the stand, Brand B, with its palette solar
// (deploy/compose/wallet/brands.sql).
export const brandB = `http://brand-b.localhost:${port}`;

// The settings of the brands of the stand, as the site must show them.
export const brands = [
  { url: brandA, id: brandAID, name: 'Brand A', theme: 'nord', operator: 'Brand A Operations Ltd', license: 'Stand licence A-0001' },
  { url: brandB, id: brandBID, name: 'Brand B', theme: 'solar', operator: 'Brand B Gaming GmbH', license: 'Stand licence B-0001' },
];

// A selection of the catalog, and the event and market it belongs to.
export type CatalogEvent = {
  event_id: string;
  home_team?: string;
  away_team?: string;
  league?: string;
  state?: string;
  starts_at?: string;
  minute?: number;
  markets?: { market_id: string; kind?: string; status?: string; selections?: { selection_id: string; kind?: string }[] }[];
};

// catalogEvents reads the catalog of brand A through the proxy, as a guest.
export async function catalogEvents(request: APIRequestContext): Promise<CatalogEvent[]> {
  const response = await request.get(`${brandA}/api/catalog/events`);
  expect(response.status()).toBe(200);
  return ((await response.json()).events as CatalogEvent[]).filter((e) => e.home_team !== undefined);
}

// deposit tops the account of a player up by the demo deposit of BFF.
export async function deposit(request: APIRequestContext, token: string, amount: string, currency = 'USD'): Promise<void> {
  const response = await request.post(`${brandA}/api/deposits`, {
    headers: { Authorization: `Bearer ${token}`, 'Idempotency-Key': randomUUID() },
    data: { amount, currency },
  });
  expect(response.status(), await response.text()).toBe(200);
}

// signInOnSite signs the player in through the form of the site.
export async function signInOnSite(page: Page, player: Player): Promise<void> {
  await page.goto(`${brandA}/signin`);
  await page.getByLabel('Почта').fill(player.email);
  await page.getByLabel('Пароль').fill(player.password);
  await page.getByRole('button', { name: 'Войти' }).click();
  await expect(page.getByRole('link', { name: 'Профиль' })).toBeVisible({ timeout: 15_000 });
}

// sumOf adds decimal strings exactly, as the ledger does.
export function sumOf(amounts: string[]): string {
  const scale = 18;
  let total = 0n;
  for (const amount of amounts) {
    const negative = amount.startsWith('-');
    const [whole, fraction = ''] = amount.replace('-', '').split('.');
    const units = BigInt(whole) * 10n ** BigInt(scale) + BigInt(fraction.padEnd(scale, '0'));
    total += negative ? -units : units;
  }
  return total.toString();
}

// placeBet bets 1 USD by the API on an upcoming match at odds of 1.01. The
// wallet accepts odds at or below its line's and records the line version
// without checking it. A refused selection — its market just closed, or the
// wallet's line not loaded yet at the start of a run — is skipped, and the
// catalog read again, for 30 s at most.
export async function placeBet(request: APIRequestContext, token: string): Promise<string> {
  const refusals = new Set<string>();
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    const selections = (await catalogEvents(request))
      .filter((event) => event.state === 'EVENT_STATE_PREMATCH')
      .flatMap((event) => (event.markets ?? []).filter((market) => market.status === 'MARKET_STATUS_OPEN'))
      .flatMap((market) => (market.selections ?? []).map((selection) => selection.selection_id));
    for (const selection of selections.slice(0, 10)) {
      const response = await request.post(`${brandA}/api/bets`, {
        headers: { Authorization: `Bearer ${token}`, 'Idempotency-Key': randomUUID() },
        data: { selections: [{ selection_id: selection, odds: '1.01', odds_version: 1 }], stake: '1', currency: 'USD' },
      });
      if (response.status() === 201) {
        return (await response.json()).bet.bet_id as string;
      }
      expect(response.status(), await response.text()).toBe(422);
      refusals.add((await response.json()).code as string);
    }
    await new Promise((resume) => setTimeout(resume, 1000));
  }
  throw new Error(`no selection of the catalog took a bet in 30 s; refusals: ${[...refusals].join(', ')}`);
}

// signInAtTheRealm goes through the pages of the realm: the user name, then
// the password.
export async function signInAtTheRealm(page: Page, username: string): Promise<void> {
  await page.locator('#username').fill(username);
  await page.locator('#kc-login').click();
  await page.locator('#password').fill(process.env.KEYCLOAK_TEST_USER_PASSWORD ?? '');
  await page.locator('#kc-login').click();
}

// signInToBackOffice signs a staff user in the way a person does: the
// sign-in screen, the realm's form, then the menu of the back-office. Root
// gets the overview only once it picks a brand.
export async function signInToBackOffice(page: Page, username: string): Promise<void> {
  await page.goto(`${backOffice}/`);
  await page.getByRole('link', { name: 'Войти' }).click();
  await signInAtTheRealm(page, username);
  await expect(page.getByRole('navigation', { name: 'Разделы back-office' })).toBeVisible({ timeout: 15_000 });
}

// A brand route of BFF: root names its brand in every request of one.
const brandRoute = /\/api\/(bets|entries|admin\/players|admin\/brand)(\/|\?|$)/;

// BrandAnswer is a request of a brand route the page made, and its status.
export type BrandAnswer = { url: URL; status: number };

// watchBrandRoutes keeps every answer to a brand route the page gets from
// now on.
export function watchBrandRoutes(page: Page): BrandAnswer[] {
  const answers: BrandAnswer[] = [];
  page.on('response', (response) => {
    if (brandRoute.test(response.url())) {
      answers.push({ url: new URL(response.url()), status: response.status() });
    }
  });
  return answers;
}

// outOfBrand lists the answers that did not name brandId, or that BFF
// refused for the brand: 400 or 404.
export function outOfBrand(answers: BrandAnswer[], brandId: string): string[] {
  return answers.filter((a) => a.url.searchParams.get('brand_id') !== brandId || a.status === 400 || a.status === 404).map((a) => `${a.status} ${a.url}`);
}

// inBrand is the address of a back-office screen in root's brand.
export function inBrand(path: string, brandId: string): string {
  return `${path}${path.includes('?') ? '&' : '?'}brand=${brandId}`;
}

// canaryForms are the encodings the soak canary searches for (MEC-PII): the
// marker itself, hex in either case, and both base64 alphabets at each of
// the three offsets in a 3-byte group, keeping only the characters that
// depend on the marker alone.
export function canaryForms(marker: string): string[] {
  const hex = Buffer.from(marker).toString('hex');
  const forms = new Set([marker, hex, hex.toUpperCase()]);
  for (const shift of [0, 1, 2]) {
    const skip = (3 - shift) % 3;
    const core = Buffer.from(marker.slice(skip, skip + Math.floor((marker.length - skip) / 3) * 3));
    forms.add(core.toString('base64').replace(/=+$/, ''));
    forms.add(core.toString('base64url'));
  }
  return [...forms];
}
