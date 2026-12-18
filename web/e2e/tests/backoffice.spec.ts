import AxeBuilder from '@axe-core/playwright';
import { randomBytes, randomUUID } from 'node:crypto';
import { expect, test, type APIRequestContext, type APIResponse, type Page } from '@playwright/test';
import {
  backOffice,
  bearerOf,
  brandAID,
  brandBID,
  brands,
  canaryForms,
  catalogEvents,
  compose,
  deposit,
  erase,
  fetchFromPage,
  inBrand,
  outOfBrand,
  pageHeader,
  placeBet,
  readFromPage,
  signInAtTheRealm,
  signInFromPage,
  signInToBackOffice,
  signUp,
  sumOf,
  watchBrandRoutes,
  type Player,
} from './stand.js';

// The back-office (AC-100009 on the screen, AC-100010, AC-100012): the staff
// signs in with a code and PKCE, reads its own brand's bets, settles
// and voids them from the card as its role allows, and never receives a
// player's personal data.

// The period «today» starts at the browser's midnight. CI runs in UTC, where
// that is UTC midnight too; a zone of its own tells the two apart.
test.use({ timezoneId: 'Asia/Kolkata' });

const shortBet = (id: string) => `bet_${id.slice(-6)}`;
const maskPlayer = (id: string) => `pl_${id.slice(-6)}`;

// aPlayerWithBets signs a player up, tops it up and places bets of 1 USD.
async function aPlayerWithBets(request: APIRequestContext, count: number, options: Parameters<typeof signUp>[1] = {}): Promise<{ player: Player; bets: string[] }> {
  const player = await signUp(request, options);
  const token = await bearerOf(request, player);
  await deposit(request, token, '10');
  const bets: string[] = [];
  for (let i = 0; i < count; i++) {
    bets.push(await placeBet(request, token));
  }
  return { player, bets };
}

const betRow = (page: Page, bet: string) => page.getByRole('row').filter({ has: page.getByRole('link', { name: shortBet(bet), exact: true }) });

const latch = (page: Page, name: string) => page.locator('li').filter({ has: page.locator('code', { hasText: new RegExp(`^${name}$`) }) });

function expectUnindexed(response: APIResponse): void {
  const headers = response.headers();
  expect(headers['x-robots-tag'], response.url()).toBe('noindex');
  expect(headers['x-content-type-options'], response.url()).toBe('nosniff');
  expect(headers['content-security-policy'], response.url()).toContain("frame-ancestors 'none'");
  expect(headers['content-security-policy'], response.url()).toContain("default-src 'self'");
  expect(headers['content-security-policy'], response.url()).not.toContain('unsafe-inline');
}

// index.html's inline scripts run by their answer's nonce and by nothing
// else: the CSP allows no other inline script.
function expectNonced(response: APIResponse, html: string): string {
  const nonce = /'nonce-([\w-]+)'/.exec(response.headers()['content-security-policy'] ?? '')?.[1] ?? '';
  expect(nonce, 'the CSP names a nonce').not.toBe('');
  const scripts = [...html.matchAll(/<script\b[^>]*>/g)].map((match) => match[0]);
  expect(scripts.length, 'index.html has its inline scripts').toBeGreaterThan(0);
  expect(scripts.filter((tag) => !tag.includes(`nonce="${nonce}"`))).toEqual([]);
  return nonce;
}

// web-proxy serves the back-office build: any screen's address answers
// index.html, but a missing asset is 404, never a page a browser would try
// to run as a script. No answer is indexed, sniffed or framed.
test('the proxy serves the back-office build, unindexed', async ({ request }) => {
  const screen = await request.get(`${backOffice}/bets/${randomUUID()}`);
  expect(screen.status()).toBe(200);
  expect(screen.headers()['content-type']).toMatch(/^text\/html/);
  expectUnindexed(screen);

  const html = await screen.text();
  const nonce = expectNonced(screen, html);
  const again = await request.get(`${backOffice}/`);
  expect(expectNonced(again, await again.text()), 'every answer has a nonce of its own').not.toBe(nonce);

  const entry = html.match(/\/assets\/entry\.client-[\w-]+\.js/)?.[0];
  expect(entry, 'index.html loads the entry of the app').toBeTruthy();
  const script = await request.get(`${backOffice}${entry}`);
  expect(script.status()).toBe(200);
  expect(script.headers()['content-type']).toMatch(/javascript/);
  expectUnindexed(script);

  const missing = await request.get(`${backOffice}/assets/entry.client-missing.js`);
  expect(missing.status()).toBe(404);
  expectUnindexed(missing);
});

// The code flow with PKCE, from the back-office's sign-in screen to its
// overview; the cookies stay out of the script's reach.
test('a staff member signs in to the back-office with a code and PKCE', async ({ page }) => {
  await page.goto(`${backOffice}/`);
  await expect(page.getByRole('heading', { name: 'Вход в back-office' })).toBeVisible();
  await page.getByRole('link', { name: 'Войти' }).click();
  await page.waitForURL(/\/protocol\/openid-connect\/auth\?/);
  const authorize = new URL(page.url());
  expect(authorize.searchParams.get('client_id')).toBe('pocketbook-bff-staff');
  expect(authorize.searchParams.get('code_challenge_method')).toBe('S256');
  expect(authorize.searchParams.get('code_challenge')).toBeTruthy();

  await signInAtTheRealm(page, 'finance-a');
  await expect(page.getByRole('heading', { name: 'Обзор', level: 1 })).toBeVisible();
  const menu = page.getByRole('complementary');
  await expect(menu).toContainText('Роль: finance');
  await expect(menu).toContainText('Бренд: Brand A');
  expect(await page.evaluate(() => document.cookie)).toBe('');

  await page.getByRole('button', { name: 'Выйти' }).click();
  await expect(page.getByRole('heading', { name: 'Вход в back-office' })).toBeVisible();
  expect((await fetchFromPage(page, '/api/session')).status).toBe(401);
});

// The realm itself refuses a password for the staff client. The grant runs
// inside the Keycloak container, which holds the client's secret, so the
// secret never reaches the tests; with the right secret, the refusal can
// only be the grant's.
test('the realm refuses a password grant to the staff client', () => {
  const grant = [
    'body="grant_type=password&client_id=pocketbook-bff-staff&client_secret=${KEYCLOAK_BFF_STAFF_CLIENT_SECRET}&username=support-a&password=${KEYCLOAK_TEST_USER_PASSWORD}"',
    'exec 3<>/dev/tcp/127.0.0.1/8080',
    `printf 'POST /realms/pocketbook/protocol/openid-connect/token HTTP/1.1\\r\\nHost: localhost:8080\\r\\nContent-Type: application/x-www-form-urlencoded\\r\\nContent-Length: %s\\r\\nConnection: close\\r\\n\\r\\n%s' "\${#body}" "$body" >&3`,
    // The status and the error only: a token, if one came, is not printed.
    `grep -a -o -e '^HTTP/1.1 [0-9]*' -e '"error":"[a-z_]*"' -e '"error_description":"[^"]*"' <&3`,
  ].join('\n');
  const answer = compose('exec', '--no-TTY', 'keycloak', 'bash', '-c', grant);
  expect(answer).toContain('HTTP/1.1 400');
  expect(answer).toContain('"error":"unauthorized_client"');
  expect(answer).toContain('Client not allowed for direct access grants');
});

// A player is not staff: its token gets 403 from the back-office routes,
// and its session on the back-office host gets the gate, not a screen.
test('a player gets 403 from the back-office', async ({ page, request }) => {
  const player = await signUp(request);
  try {
    const token = await bearerOf(request, player);
    const bet = randomUUID();
    for (const [method, path, data] of [
      ['GET', '/admin/players'],
      ['POST', '/admin/players/search', { email: player.email }],
      ['GET', '/admin/brand'],
      ['PUT', '/admin/brand', {}],
      ['POST', `/admin/bets/${bet}/void`],
      ['POST', `/admin/bets/${bet}/settle`, { outcome: 'win' }],
    ] as const) {
      const response = await request.fetch(`${backOffice}/api${path}`, { method, headers: { Authorization: `Bearer ${token}` }, data });
      expect(response.status(), `${method} ${path}`).toBe(403);
    }

    await page.goto(`${backOffice}/`);
    // The SPA's refresh in flight would clear the cookies of the sign-in.
    await expect(page.getByRole('link', { name: 'Войти' })).toBeVisible();
    const opened = await signInFromPage(page, player);
    expect(opened.status, opened.body).toBe(200);
    await page.reload();
    await expect(page.getByText('У этой учётной записи нет роли сотрудника')).toBeVisible();
    expect((await fetchFromPage(page, '/api/admin/players')).status).toBe(403);
  } finally {
    await erase(request, player);
  }
});

// The brand's bets filter by status and by when they were accepted; the
// filters live in the address and apply at once.
test("the brand's bets filter by status and period", async ({ page, request }) => {
  const { player, bets } = await aPlayerWithBets(request, 2);
  const [kept, voided] = bets;
  try {
    await signInToBackOffice(page, 'admin-a');
    await readFromPage(page, `/api/admin/bets/${voided}/void`, { method: 'POST', headers: pageHeader });

    await page.getByRole('link', { name: 'Ставки', exact: true }).click();
    await expect(betRow(page, kept)).toBeVisible();
    await expect(betRow(page, voided)).toBeVisible();

    const statuses = () => page.locator('tbody [data-status]').evaluateAll((cells) => [...new Set(cells.map((cell) => cell.getAttribute('data-status')))]);
    await page.getByLabel('Статус').selectOption('voided');
    await expect(page).toHaveURL(/status=voided/);
    await expect(betRow(page, voided)).toBeVisible();
    await expect(betRow(page, kept)).toHaveCount(0);
    expect(await statuses()).toEqual(['voided']);

    await page.getByLabel('Статус').selectOption('accepted');
    await expect(betRow(page, kept)).toBeVisible();
    await expect(betRow(page, voided)).toHaveCount(0);
    expect(await statuses()).toEqual(['accepted']);

    // «Today» asks BFF for the bets from the browser's midnight on, and
    // every row was accepted today.
    await page.getByLabel('Статус').selectOption('all');
    await expect(betRow(page, voided)).toBeVisible();
    const midnight = await page.evaluate(() => {
      const now = new Date();
      return new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
    });
    // Shorter than the test: a request that never comes fails here, and the
    // player is still erased.
    const asked = page.waitForRequest((r) => r.url().includes('/api/bets?') && new URL(r.url()).searchParams.get('from') === midnight, { timeout: 10_000 });
    await page.getByLabel('Период').selectOption('today');
    await asked;
    await expect(page).toHaveURL(/period=today/);
    await expect(betRow(page, kept)).toBeVisible();
    const today = await page.evaluate(() => new Intl.DateTimeFormat('ru-RU', { day: '2-digit', month: '2-digit' }).format(new Date()));
    const days = await page.locator('tbody tr > :nth-child(2)').evaluateAll((cells) => [...new Set(cells.map((cell) => (cell.textContent ?? '').slice(0, 5)))]);
    expect(days).toEqual([today]);

    const all = page.waitForRequest((r) => r.url().includes('/api/bets?') && !new URL(r.url()).searchParams.has('from'), { timeout: 10_000 });
    await page.getByLabel('Период').selectOption('all');
    await all;
    await expect(page).toHaveURL(/period=all/);
  } finally {
    await erase(request, player);
  }
});

// expectTotals opens a bet's card: the sum of its entries is the bet's
// total, and both are what BFF says — the payout less the stake once the bet
// is settled, nothing before or after a void.
async function expectTotals(page: Page, bet: string, want: string): Promise<void> {
  await page.goto(`${backOffice}/bets/${bet}`);
  const entries = page.locator('[data-entries-total]');
  await expect(entries).toBeVisible();
  const total = await page.locator('[data-bet-total]').getAttribute('data-bet-total');
  expect(await entries.getAttribute('data-entries-total')).toBe(total);
  expect(sumOf([total ?? ''])).toBe(sumOf([want]));

  const { bet: fromBff } = await readFromPage<{ bet: { status: string; stake: string; payout?: string } }>(page, `/api/bets/${bet}`);
  const { operations } = await readFromPage<{ operations: { entries: { amount: string }[] }[] }>(page, `/api/entries?bet_id=${bet}`);
  const settled = fromBff.status === 'BET_STATUS_SETTLED' ? sumOf([fromBff.payout ?? '0', `-${fromBff.stake}`]) : '0';
  expect(sumOf(operations.flatMap((operation) => operation.entries.map((entry) => entry.amount)))).toBe(settled);
  expect(sumOf([want])).toBe(settled);
  await expect(page.getByRole('alert').filter({ hasText: 'не сходятся' })).toHaveCount(0);
}

// Finance settles one bet by hand and voids another from the card; on every
// card the latches show what happened, and the entries add up to the bet's
// total.
test('finance settles by hand and voids from the card, and the entries add up', async ({ page, request }) => {
  const { player, bets } = await aPlayerWithBets(request, 3);
  const [waiting, byHand, voided] = bets;
  try {
    await signInToBackOffice(page, 'finance-a');

    await expectTotals(page, waiting, '0');
    await expect(latch(page, 'accepted_at')).not.toContainText('не ставилась');
    for (const name of ['settled_at', 'voided_at', 'manual_settlement_at']) {
      await expect(latch(page, name)).toContainText('не ставилась');
    }

    await page.goto(`${backOffice}/bets/${byHand}`);
    await page.getByRole('button', { name: 'Рассчитать вручную' }).click();
    const settle = page.getByRole('dialog', { name: `Ручной расчёт ставки ${shortBet(byHand)}` });
    await settle.getByRole('radio', { name: 'Выигрыш' }).check();
    await expect(settle.locator('[data-payout]')).toHaveAttribute('data-payout', '1.01');
    const settled = page.waitForResponse((r) => r.url().endsWith(`/api/admin/bets/${byHand}/settle`));
    await settle.getByRole('button', { name: 'Рассчитать', exact: true }).click();
    expect((await settled).status()).toBe(200);
    await expect(page.getByRole('status')).toContainText('Ставка рассчитана вручную: выигрыш.');
    await expect(latch(page, 'manual_settlement_at')).not.toContainText('не ставилась');
    await expect(page.getByRole('button', { name: 'Рассчитать вручную' })).toHaveCount(0);
    await expectTotals(page, byHand, '0.01');

    await page.goto(`${backOffice}/bets/${voided}`);
    await page.getByRole('button', { name: 'Аннулировать' }).click();
    const confirm = page.getByRole('dialog', { name: `Аннулировать ставку ${shortBet(voided)}` });
    const answered = page.waitForResponse((r) => r.url().endsWith(`/api/admin/bets/${voided}/void`));
    await confirm.getByRole('button', { name: 'Аннулировать ставку' }).click();
    expect((await answered).status()).toBe(200);
    await expect(page.getByRole('status')).toContainText('Ставка аннулирована.');
    await expect(latch(page, 'voided_at')).not.toContainText('не ставилась');
    await expect(page.getByRole('button', { name: 'Аннулировать' })).toHaveCount(0);
    await expectTotals(page, voided, '0');
  } finally {
    await erase(request, player);
  }
});

// Support reads the card but has no button that moves money, and BFF refuses
// it the actions all the same; the brand's settings are read only.
test('support sees no action button and gets 403 for an action', async ({ page, request }) => {
  const { player, bets } = await aPlayerWithBets(request, 1);
  const [bet] = bets;
  try {
    await signInToBackOffice(page, 'support-a');
    await page.goto(`${backOffice}/bets/${bet}`);
    await expect(page.locator('[data-entries-total]')).toBeVisible();
    await expect(page.getByRole('button', { name: 'Рассчитать вручную' })).toHaveCount(0);
    await expect(page.getByRole('button', { name: 'Аннулировать' })).toHaveCount(0);
    for (const [path, body] of [
      [`/api/admin/bets/${bet}/void`, undefined],
      [`/api/admin/bets/${bet}/settle`, { outcome: 'win' }],
    ] as const) {
      const answer = await fetchFromPage(page, path, { method: 'POST', headers: pageHeader, body });
      expect(answer.status, path).toBe(403);
    }
    const { bet: after } = await readFromPage<{ bet: { voided_at?: string; manual_settlement_at?: string } }>(page, `/api/bets/${bet}`);
    expect(after.voided_at).toBeUndefined();
    expect(after.manual_settlement_at).toBeUndefined();

    await page.goto(`${backOffice}/brand`);
    await expect(page.getByText('Править настройки может только admin.')).toBeVisible();
    await expect(page.getByLabel('Название бренда')).toBeDisabled();
    await expect(page.getByRole('button', { name: 'Сохранить' })).toHaveCount(0);
    expect((await fetchFromPage(page, '/api/admin/brand', { method: 'PUT', headers: pageHeader, body: {} })).status).toBe(403);
  } finally {
    await erase(request, player);
  }
});

// The admin saves the brand settings from the version it read; beside them
// stand the public settings the site's guests get by the domain.
test('an admin saves the brand settings', async ({ page }) => {
  await signInToBackOffice(page, 'admin-a');
  await page.getByRole('link', { name: 'Бренд', exact: true }).click();
  await expect(page.getByLabel('Название бренда')).toHaveValue('Brand A');
  await expect(page.getByRole('region', { name: 'Что видит гость сайта' })).toContainText('Brand A');
  const saved = page.waitForResponse((r) => r.url().endsWith('/api/admin/brand') && r.request().method() === 'PUT');
  await page.getByRole('button', { name: 'Сохранить' }).click();
  expect((await saved).status()).toBe(200);
  await expect(page.getByRole('status')).toContainText('Настройки сохранены');
});

// The staff of brand A sees no bet, player or entry of brand B.
test('the staff of one brand sees nothing of another', async ({ page, request }) => {
  const { player: stranger, bets } = await aPlayerWithBets(request, 1, { brandId: brands[1].id });
  const [bet] = bets;
  try {
    await signInToBackOffice(page, 'admin-a');
    await page.goto(`${backOffice}/bets/${bet}`);
    await expect(page.getByText('Ставки нет в вашем бренде.')).toBeVisible();

    // Each list is on the screen before it is searched: an absence on a
    // screen still loading proves nothing.
    await page.goto(`${backOffice}/bets?period=today`);
    await expect(page.getByRole('table', { name: 'Ставки бренда' }).or(page.getByText('Ставок с такими условиями нет.'))).toBeVisible();
    await expect(page.getByRole('link', { name: shortBet(bet) })).toHaveCount(0);
    const answer = await readFromPage<{ bets?: { player_id: string }[] }>(page, '/api/bets?page_size=100');
    expect((answer.bets ?? []).filter((b) => b.player_id === stranger.id)).toEqual([]);

    await page.goto(`${backOffice}/players`);
    await expect(page.getByRole('table', { name: 'Игроки бренда' })).toBeVisible();
    await expect(page.getByRole('link', { name: maskPlayer(stranger.id ?? '') })).toHaveCount(0);

    await page.goto(`${backOffice}/entries?player=${stranger.id}`);
    await expect(page.getByText('У игрока нет проводок в этом бренде.')).toBeVisible();
    await expect(page.locator('[data-amount]')).toHaveCount(0);
  } finally {
    await erase(request, stranger);
  }
});

// The back-office screens, with a bet and a player of the brand.
async function screens(request: APIRequestContext, bet: string, player: string): Promise<string[]> {
  const event = (await catalogEvents(request))[0];
  return ['/', '/bets', `/bets/${bet}`, '/line', `/line/${event.event_id}`, '/players', `/entries?player=${player}`, '/brand', '/no-such-screen'];
}

// MEC-PII: no answer the back-office gets carries a player's name or email.
// The player of the test is marked as the soak program marks its own, and
// the staff goes over every screen and finds it by its email; root too, in
// brand A, with the list of the brands among its answers.
for (const staff of ['support-a', 'root']) {
  test(`no response the back-office receives carries personal data, for ${staff}`, async ({ page, request }) => {
    const alphabet = 'abcdefghijklmnopqrstuvwxyz0123456789';
    const marker = `pii${Array.from(randomBytes(17), (byte) => alphabet[byte % alphabet.length]).join('')}`;
    const { player, bets } = await aPlayerWithBets(request, 1, { fullName: `Canary ${marker}`, email: `${marker}@example.test` });
    const at = (path: string) => (staff === 'root' ? inBrand(path, brandAID) : path);
    try {
      const host = new URL(backOffice).host;
      const bodies: Promise<string>[] = [];
      page.on('response', (response) => {
        if (new URL(response.url()).host === host) {
          bodies.push(response.text().then((body) => `${response.url()}\n${body}`, () => response.url()));
        }
      });
      await signInToBackOffice(page, staff);
      const answers = watchBrandRoutes(page);
      for (const path of await screens(request, bets[0], player.id ?? '')) {
        await page.goto(`${backOffice}${at(path)}`);
        await page.waitForLoadState('networkidle');
      }
      // The list holds the player, newest first, by its mask alone.
      await page.goto(`${backOffice}${at('/players')}`);
      await expect(page.getByRole('table', { name: 'Игроки бренда' }).getByRole('link', { name: maskPlayer(player.id ?? '') })).toBeVisible();
      await page.getByLabel('Почта игрока').fill(player.email);
      await page.getByRole('button', { name: 'Найти' }).click();
      await expect(page.getByRole('table', { name: 'Найден игрок' }).getByRole('link', { name: maskPlayer(player.id ?? '') })).toBeVisible();

      const forms = canaryForms(marker);
      const read = await Promise.all(bodies);
      expect(read.length).toBeGreaterThan(20);
      if (staff === 'root') {
        expect(read.some((body) => body.split('\n')[0].includes('/api/admin/brands'))).toBe(true);
        expect(answers.some((a) => a.url.pathname === '/api/bets' && a.url.searchParams.get('page_size') === '20'), "the overview's latest bets").toBe(true);
        expect(outOfBrand(answers, brandAID)).toEqual([]);
      }
      expect(read.filter((body) => forms.some((form) => body.includes(form))).map((body) => body.split('\n')[0])).toEqual([]);
    } finally {
      await erase(request, player);
    }
  });
}

async function expectAccessible(page: Page, state: string): Promise<void> {
  const result = await new AxeBuilder({ page }).analyze();
  const grave = result.violations.filter((v) => v.impact === 'serious' || v.impact === 'critical');
  expect(grave.map((v) => `${state}: ${v.id} ${v.nodes.map((n) => n.target.join(' ')).join(', ')}`)).toEqual([]);
}

async function expectTargets(page: Page, state: string): Promise<void> {
  const small = await page.evaluate(() =>
    [...document.querySelectorAll('a[href], button, input, select, textarea, summary, [tabindex]:not([tabindex="-1"])')]
      .map((element) => {
        const target = element.matches('input[type="checkbox"], input[type="radio"]') ? (element.closest('label') ?? element) : element;
        const box = target.getBoundingClientRect();
        return { what: target.outerHTML.slice(0, 80), width: box.width, height: box.height };
      })
      .filter((box) => box.width > 0 && box.height > 0 && (box.width < 44 || box.height < 44)),
  );
  expect(small, state).toEqual([]);
}

// Axe finds nothing serious or critical on any back-office screen, dialogs
// and sign-in included, and every target is 44 × 44. The back-office has one
// palette for all brands (bo-*); staff from both brands go over it, with the
// roles that see the most, and root in brand B and before it picks a brand.
for (const { staff, brandId } of [
  { staff: 'finance-a', brandId: brandAID },
  { staff: 'admin-b', brandId: brandBID },
  { staff: 'root', brandId: brandBID },
]) {
  test(`axe finds nothing serious on the back-office for ${staff}`, async ({ page, request }) => {
    test.setTimeout(120_000);
    const { player, bets } = await aPlayerWithBets(request, 1, { brandId });
    const at = (path: string) => (staff === 'root' ? inBrand(path, brandId) : path);
    try {
      await page.goto(`${backOffice}/`);
      await expect(page.getByRole('heading', { name: 'Вход в back-office' })).toBeVisible();
      await expectAccessible(page, 'sign-in');
      await expectTargets(page, 'sign-in');
      await signInToBackOffice(page, staff);
      if (staff === 'root') {
        await expect(page.getByText('Выберите бренд в меню слева')).toBeVisible();
        await expectAccessible(page, 'no brand');
        await expectTargets(page, 'no brand');
      }
      const answers = watchBrandRoutes(page);
      for (const path of await screens(request, bets[0], player.id ?? '')) {
        await page.goto(`${backOffice}${at(path)}`);
        await page.waitForLoadState('networkidle');
        await expectAccessible(page, path);
        await expectTargets(page, path);
      }
      if (staff === 'root') {
        expect(answers.some((a) => a.url.pathname === '/api/bets' && a.url.searchParams.get('page_size') === '20'), "the overview's latest bets").toBe(true);
        expect(outOfBrand(answers, brandId)).toEqual([]);
      }
      await page.goto(`${backOffice}${at(`/bets/${bets[0]}`)}`);
      for (const action of ['Рассчитать вручную', 'Аннулировать']) {
        await page.getByRole('button', { name: action }).click();
        await expect(page.getByRole('dialog')).toBeVisible();
        await expectAccessible(page, action);
        await expectTargets(page, action);
        await page.keyboard.press('Escape');
        await expect(page.getByRole('dialog')).toHaveCount(0);
      }
    } finally {
      await erase(request, player);
    }
  });
}
