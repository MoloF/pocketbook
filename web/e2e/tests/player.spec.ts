import AxeBuilder from '@axe-core/playwright';
import { expect, test, type Page } from '@playwright/test';
import { bearerOf, brandA, catalogEvents, deposit, erase, fetchFromPage, signInOnSite, signUp, sumOf, type CatalogEvent, type Player } from './stand.js';

// AC-100006: the path of a player in the browser. A bet is either accepted
// or not, the balance changes by the answer of BFF only, a refusal says
// what became of the money, and the result of the feed settles the bet.

// liveTotal opens the page of a live match with an open total whose both
// selections, over and under, have odds: the lines of the feed are halves,
// so when the match ends exactly one of them is won. The youngest matches
// come first, which have the most of their minute left.
async function liveTotal(page: Page): Promise<{ event: CatalogEvent; selections: string[] }> {
  let found: { event: CatalogEvent; selections: string[] } | undefined;
  // At the start of a run the matches of the feed have not kicked off: the
  // catalog is asked again until one is live with both sides quoted.
  await expect
    .poll(
      async () => {
        found = await quotedTotal(page);
        return found !== undefined;
      },
      { message: 'no live match with both sides of an open total quoted', timeout: 2 * 60_000, intervals: [2000] },
    )
    .toBe(true);
  return found as { event: CatalogEvent; selections: string[] };
}

// quotedTotal tries the live matches of the catalog once, the one that
// started last first, and opens the first whose total has both sides
// quoted. A match of the profile e2e is played for 45 s from its start, and
// its minute in the catalog changes only with a period: a match that
// started over 20 s ago may end, and close its total, while the test bets.
async function quotedTotal(page: Page): Promise<{ event: CatalogEvent; selections: string[] } | undefined> {
  const candidates = (await catalogEvents(page.request))
    .filter((event) => event.state === 'EVENT_STATE_LIVE' && event.starts_at !== undefined && Date.parse(event.starts_at) >= Date.now() - 20_000)
    .sort((a, b) => Date.parse(b.starts_at as string) - Date.parse(a.starts_at as string));
  for (const event of candidates) {
    const total = event.markets?.find((m) => m.kind === 'total' && m.status === 'MARKET_STATUS_OPEN' && (m.selections ?? []).length === 2);
    if (total === undefined) {
      continue;
    }
    const selections = (total.selections ?? []).map((s) => s.selection_id);
    await page.goto(`${brandA}/event/${event.event_id}`);
    try {
      for (const selection of selections) {
        await page.locator(`[data-selection="${selection}"]:not([disabled]) [data-odds]`).waitFor({ timeout: 5000 });
      }
      return { event, selections };
    } catch {
      // One side has no odds or is suspended: the next match.
    }
  }
  return undefined;
}

// AC-100012: axe finds nothing serious or critical in a state of the slip
// of a player, as on every screen.
async function expectAccessible(page: Page, state: string): Promise<void> {
  const result = await new AxeBuilder({ page }).analyze();
  const grave = result.violations.filter((v) => v.impact === 'serious' || v.impact === 'critical');
  expect(grave.map((v) => `${state}: ${v.id} ${v.nodes.map((n) => n.target.join(' ')).join(', ')}`)).toEqual([]);
}

// The balance the header shows, the text of its account.
const headerBalance = (page: Page) => page.getByRole('button', { name: /^Счёт и валюта/ });

const usd = (amount: string) =>
  new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'USD', minimumFractionDigits: 2, maximumFractionDigits: 2, roundingMode: 'trunc' }).format(amount as Intl.StringNumericLiteral);

test('a player signs up, tops up, bets from the slip and sees a bet won', async ({ page }) => {
  test.setTimeout(5 * 60_000);
  const player: Player = { email: `e2e-${crypto.randomUUID()}@example.test`, password: `pw-${crypto.randomUUID()}` };
  await page.goto(`${brandA}/signup`);
  await page.getByLabel('Имя и фамилия').fill('E2E Player');
  await page.getByLabel('Почта').fill(player.email);
  await page.getByLabel('Пароль').fill(player.password);
  await page.getByLabel('Валюта счёта').selectOption('USD');
  await page.getByRole('button', { name: 'Зарегистрироваться' }).click();
  await expect(page.getByRole('link', { name: 'Профиль' })).toBeVisible({ timeout: 30_000 });

  try {
    await page.getByRole('link', { name: 'Пополнить' }).click();
    await page.getByLabel('Сумма пополнения, USD').fill('100');
    await page.getByRole('button', { name: 'Пополнить счёт' }).click();
    await expect(page.getByRole('status')).toContainText('Счёт пополнен');
    await expect(headerBalance(page)).toContainText(usd('100'));

    const { selections } = await liveTotal(page);
    for (const selection of selections) {
      await page.locator(`[data-selection="${selection}"]`).click();
    }
    await page.getByLabel('Сумма на каждую ставку, USD').fill('1');
    await expectAccessible(page, 'a filled slip');

    // The answer of BFF is held back: until it comes, the balance stays.
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => (release = resolve));
    let sent: () => void = () => {};
    const reached = new Promise<void>((resolve) => (sent = resolve));
    await page.route('**/api/bets', async (route) => {
      sent();
      await held;
      await route.continue();
    });
    const answers: { available: string }[] = [];
    page.on('response', async (response) => {
      if (response.url().endsWith('/api/bets') && response.request().method() === 'POST' && response.status() === 201) {
        answers.push((await response.json()).balance);
      }
    });
    await page.getByRole('button', { name: 'Сделать ставки: 2' }).click();
    // The first bet is on its way and its answer held: the balance stays.
    await reached;
    await expect(headerBalance(page)).toContainText(usd('100'));
    release();
    const accepted = page.getByRole('status').filter({ hasText: 'Ставки приняты' });
    await expect(accepted).toBeVisible({ timeout: 30_000 });
    await expectAccessible(page, 'the bets accepted');
    expect(answers).toHaveLength(2);
    // The slip shows the two stakes it reserved and the balance of the last
    // answer of BFF. The header is not asked for that balance: the match of
    // the bets may end within seconds, and the header then shows the
    // balance after the settlement.
    await expect(accepted.getByText(usd('2'), { exact: true })).toBeVisible();
    await expect(accepted.locator('[data-balance]')).toHaveText(usd(answers[1].available));
    await page.unroute('**/api/bets');

    // The match ends within a minute and settles both bets: one of the two
    // won, or both returned when the result of the total is void, which
    // feed-simulator gives 2 % of the markets.
    await page.getByRole('link', { name: 'Мои ставки' }).first().click();
    const settled = page.locator('[data-status="won"], [data-status="lost"], [data-status="voided"]');
    await expect(settled).toHaveCount(2, { timeout: 4 * 60_000 });
    if ((await page.locator('[data-status="voided"]').count()) === 2) {
      await expect(page.locator('[data-status="voided"]').first()).toContainText('Возврат');
      // The payout cell follows the status: a void returns the stake.
      await expect(page.locator('[data-status="voided"] + td')).toHaveText([usd('1'), usd('1')]);
    } else {
      await expect(page.locator('[data-status="won"]')).toHaveCount(1);
      await expect(page.locator('[data-status="lost"]')).toHaveCount(1);
      await expect(page.locator('[data-status="won"]')).toContainText('Выиграла');
    }

    // The entries of the placements move the stake from the cash of the
    // player to its hold: each such operation sums to zero.
    const bets = JSON.parse((await fetchFromPage(page, '/api/bets')).body).bets as { bet_id: string }[];
    for (const bet of bets) {
      const operations = JSON.parse((await fetchFromPage(page, `/api/entries?bet_id=${bet.bet_id}`)).body).operations as { kind: string; entries: { amount: string }[] }[];
      const placement = operations.find((o) => o.kind === 'hold');
      expect(placement, JSON.stringify(operations)).toBeDefined();
      expect(sumOf((placement?.entries ?? []).map((e) => e.amount))).toBe('0');
    }
  } finally {
    await erase(page.request, player);
  }
});

// routeOdds puts odds of its own on a selection in every message of
// realtime-service to the page, and passes everything else as it is.
async function routeOdds(page: Page, selection: () => string, odds: string): Promise<void> {
  await page.routeWebSocket(/\/ws\?/, (ws) => {
    const server = ws.connectToServer();
    ws.onMessage((message) => server.send(message));
    server.onMessage((message) => {
      const text = typeof message === 'string' ? message : message.toString();
      ws.send(text.replace(new RegExp(`("selection_id":"${selection()}"[^}]*"odds":")[0-9.]+"`, 'g'), `$1${odds}"`));
    });
  });
}

for (const refusal of [
  { name: 'odds the line no longer has are refused ODDS_CHANGED with the new ones', odds: '50.00', acceptHigher: true },
  { name: 'without the box of higher odds, odds that rose are refused', odds: '1.01', acceptHigher: false },
]) {
  test(refusal.name, async ({ page, request }) => {
    const player = await signUp(request);
    try {
      await deposit(request, await bearerOf(request, player), '50');
      let target = '';
      await routeOdds(page, () => target, refusal.odds);
      await signInOnSite(page, player);
      const { event, selections } = await liveTotal(page);
      target = selections[0];
      // The page is opened again: the odds of the target change from now on.
      await page.goto(`${brandA}/event/${event.event_id}`);
      const button = page.locator(`[data-selection="${target}"]`);
      await expect(button.locator('[data-odds]')).toHaveText(refusal.odds, { timeout: 20_000 });
      await button.click();
      await page.getByLabel('Сумма ставки, USD').fill('1');
      if (!refusal.acceptHigher) {
        await page.getByLabel('Принимать ставку, если коэффициент вырос').uncheck();
      }
      const answer = page.waitForResponse((r) => r.url().endsWith('/api/bets') && r.request().method() === 'POST');
      await page.getByRole('button', { name: 'Сделать ставку' }).click();
      const refused = await answer;
      expect(refused.status()).toBe(422);
      const body = await refused.json();
      expect(body.code).toBe('ODDS_CHANGED');
      await expect(page.getByRole('alert')).toContainText('Коэффициент изменился, ставка не принята. Деньги не списаны.');
      await expectAccessible(page, 'ODDS_CHANGED');
      await expect(page.getByRole('button', { name: new RegExp(`^Поставить по ${body.current_odds.replace('.', '\\.')}`) })).toBeVisible();
      await expect(headerBalance(page)).toContainText(usd('50'));
    } finally {
      await erase(request, player);
    }
  });
}
