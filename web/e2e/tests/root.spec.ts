import { randomUUID } from 'node:crypto';
import { expect, test, type APIRequestContext, type Page } from '@playwright/test';
import {
  backOffice,
  bearerOf,
  brandA,
  brandAID,
  brandBID,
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
  signInToBackOffice,
  signUp,
  watchBrandRoutes,
  type Player,
} from './stand.js';

// Root (DEC-100192, DEC-100193): the staff of every brand. It signs in with
// a code and PKCE only, picks its brand in the menu, and every request of a
// brand names it. The staff of one brand still sees nothing of another and
// may not name a brand at all.

const shortBet = (id: string) => `bet_${id.slice(-6)}`;
const maskPlayer = (id: string) => `pl_${id.slice(-6)}`;

async function aPlayerWithABet(request: APIRequestContext, brandId: string): Promise<{ player: Player; bet: string }> {
  const player = await signUp(request, { brandId });
  const token = await bearerOf(request, player);
  await deposit(request, token, '10');
  return { player, bet: await placeBet(request, token) };
}

const betRow = (page: Page, bet: string) => page.getByRole('row').filter({ has: page.getByRole('link', { name: shortBet(bet), exact: true }) });

const latch = (page: Page, name: string) => page.locator('li').filter({ has: page.locator('code', { hasText: new RegExp(`^${name}$`) }) });

test('root signs in with PKCE and picks one of the brands', async ({ page }) => {
  const answers = watchBrandRoutes(page);
  await page.goto(`${backOffice}/`);
  await page.getByRole('link', { name: 'Войти' }).click();
  await page.waitForURL(/\/protocol\/openid-connect\/auth\?/);
  const authorize = new URL(page.url());
  expect(authorize.searchParams.get('client_id')).toBe('pocketbook-bff-staff');
  expect(authorize.searchParams.get('code_challenge_method')).toBe('S256');
  await signInAtTheRealm(page, 'root');

  await expect(page.getByText('Выберите бренд в меню слева')).toBeVisible({ timeout: 15_000 });
  await expect(page.getByRole('complementary')).toContainText('Роль: root');
  expect(await readFromPage(page, '/api/session')).toMatchObject({ brand_id: '', roles: ['root'] });
  // Load runs leave brands of their own on the stand: A and B are among them.
  const choice = page.getByRole('combobox', { name: 'Бренд' });
  await expect(choice.getByRole('option').first()).toHaveText('Выберите бренд');
  for (const name of ['Brand A', 'Brand B']) {
    await expect(choice.getByRole('option', { name, exact: true })).toHaveCount(1);
  }
  await page.getByRole('link', { name: 'Ставки', exact: true }).click();
  await expect(page).toHaveURL(`${backOffice}/bets`);
  await expect(page.getByText('Выберите бренд в меню слева')).toBeVisible();
  expect(answers).toEqual([]);

  // The list alone opens nothing.
  await choice.selectOption({ label: 'Brand B' });
  await expect(page).toHaveURL(`${backOffice}/bets`);
  await page.getByRole('button', { name: 'Открыть бренд' }).click();
  await expect(page).toHaveURL(`${backOffice}/bets?brand=${brandBID}`);
  await expect(page.getByRole('heading', { name: 'Ставки', level: 1 })).toBeVisible();
  expect(answers.length).toBeGreaterThan(0);
  expect(outOfBrand(answers, brandBID)).toEqual([]);
});

test("root sees and does everything in each brand, and only that brand's", async ({ page, request }) => {
  test.setTimeout(120_000);
  const a = await aPlayerWithABet(request, brandAID);
  const b = await aPlayerWithABet(request, brandBID);
  try {
    await signInToBackOffice(page, 'root');

    await page.goto(`${backOffice}${inBrand('/bets', brandAID)}`);
    await expect(betRow(page, a.bet)).toBeVisible();
    await expect(betRow(page, b.bet)).toHaveCount(0);
    await expect(betRow(page, a.bet).getByRole('cell', { name: 'Brand A', exact: true })).toBeVisible();
    await betRow(page, a.bet).getByRole('link', { name: shortBet(a.bet) }).click();
    await page.getByRole('button', { name: 'Рассчитать вручную' }).click();
    const settle = page.getByRole('dialog', { name: `Ручной расчёт ставки ${shortBet(a.bet)}` });
    await settle.getByRole('radio', { name: 'Выигрыш' }).check();
    const settled = page.waitForResponse((r) => r.url().includes(`/api/admin/bets/${a.bet}/settle?brand_id=${brandAID}`));
    await settle.getByRole('button', { name: 'Рассчитать', exact: true }).click();
    expect((await settled).status()).toBe(200);
    await expect(latch(page, 'manual_settlement_at')).not.toContainText('не ставилась');

    await page.getByRole('combobox', { name: 'Бренд' }).selectOption({ label: 'Brand B' });
    await page.getByRole('button', { name: 'Открыть бренд' }).click();
    await expect(page).toHaveURL(`${backOffice}/bets?brand=${brandBID}`);
    await expect(betRow(page, b.bet)).toBeVisible();
    await expect(betRow(page, a.bet)).toHaveCount(0);
    await page.goto(`${backOffice}${inBrand(`/bets/${b.bet}`, brandBID)}`);
    await page.getByRole('button', { name: 'Аннулировать' }).click();
    const voided = page.waitForResponse((r) => r.url().includes(`/api/admin/bets/${b.bet}/void?brand_id=${brandBID}`));
    await page.getByRole('dialog').getByRole('button', { name: 'Аннулировать ставку' }).click();
    expect((await voided).status()).toBe(200);
    await expect(latch(page, 'voided_at')).not.toContainText('не ставилась');

    await page.goto(`${backOffice}${inBrand(`/entries?player=${b.player.id}`, brandBID)}`);
    await expect(page.locator('[data-amount]').first()).toBeVisible();
    await page.goto(`${backOffice}${inBrand('/players', brandBID)}`);
    const players = page.getByRole('table', { name: 'Игроки бренда' });
    await expect(players.getByRole('link', { name: maskPlayer(b.player.id ?? '') })).toBeVisible();
    await expect(players.getByRole('link', { name: maskPlayer(a.player.id ?? '') })).toHaveCount(0);

    await page.getByRole('link', { name: 'Бренд', exact: true }).click();
    await expect(page.getByLabel('Название бренда')).toHaveValue('Brand B');
    const saved = page.waitForResponse((r) => r.url().endsWith(`/api/admin/brand?brand_id=${brandBID}`) && r.request().method() === 'PUT');
    await page.getByRole('button', { name: 'Сохранить' }).click();
    expect((await saved).status()).toBe(200);
    await expect(page.getByRole('status')).toContainText('Настройки сохранены');

    expect((await fetchFromPage(page, '/api/bets')).status).toBe(400);
    expect((await fetchFromPage(page, `/api/bets?brand_id=${randomUUID()}`)).status).toBe(404);
  } finally {
    await erase(request, a.player);
    await erase(request, b.player);
  }
});

// The password grants run inside the Keycloak container, as the test of the
// staff client does, which holds the secret of the sign-in client. The same
// grant gives a token to a member of the staff, or to a player through the
// sign-in client, so the refusal of root is the flows', not a wrong
// password's.
test('the realm gives root no token for a password', () => {
  const grant = (client: string, username: string) =>
    compose(
      'exec', '--no-TTY', 'keycloak', 'bash', '-c',
      [
        `body="grant_type=password&${client}&username=${username}&password=\${KEYCLOAK_TEST_USER_PASSWORD}"`,
        'exec 3<>/dev/tcp/127.0.0.1/8080',
        `printf 'POST /realms/pocketbook/protocol/openid-connect/token HTTP/1.1\\r\\nHost: localhost:8080\\r\\nContent-Type: application/x-www-form-urlencoded\\r\\nContent-Length: %s\\r\\nConnection: close\\r\\n\\r\\n%s' "\${#body}" "$body" >&3`,
        // The status alone: a token, if one came, is not printed.
        `grep -a -o -m 1 '^HTTP/1.1 [0-9]*' <&3`,
      ].join('\n'),
    ).trim();
  const dev = 'client_id=pocketbook-dev';
  const signin = 'client_id=pocketbook-bff-signin&client_secret=${KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET}';
  expect(grant(dev, 'root')).toBe('HTTP/1.1 401');
  expect(grant(dev, 'support-a')).toBe('HTTP/1.1 200');
  expect(grant(signin, 'root')).toBe('HTTP/1.1 401');
  expect(grant(signin, '019b2400-0000-7000-8000-00000000000a')).toBe('HTTP/1.1 200');
});

// The staff of a brand acts in its token's brand: naming a brand, its own
// or another, is 403, and so is the list of the brands.
for (const staff of ['support-a', 'finance-a', 'admin-a']) {
  test(`${staff} may not name a brand`, async ({ page, request }) => {
    const b = await aPlayerWithABet(request, brandBID);
    try {
      await signInToBackOffice(page, staff);
      for (const brandId of [brandAID, brandBID]) {
        expect((await fetchFromPage(page, `/api/bets?brand_id=${brandId}`)).status, brandId).toBe(403);
      }
      const voided = await fetchFromPage(page, `/api/admin/bets/${b.bet}/void?brand_id=${brandBID}`, { method: 'POST', headers: pageHeader });
      expect(voided.status).toBe(403);
      expect((await fetchFromPage(page, '/api/admin/brands')).status).toBe(403);
      // The player sees its bet as it was.
      const own = await request.get(`${brandA}/api/bets/${b.bet}`, { headers: { Authorization: `Bearer ${await bearerOf(request, b.player)}` } });
      expect(own.status()).toBe(200);
      expect((await own.json()).bet.voided_at).toBeUndefined();
    } finally {
      await erase(request, b.player);
    }
  });
}
