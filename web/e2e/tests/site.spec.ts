import AxeBuilder from '@axe-core/playwright';
import { expect, test, type APIRequestContext, type Page } from '@playwright/test';
import { bearerOf, brandA, brands, catalogEvents, erase, signInOnSite, signUp } from './stand.js';

// The public site (stage 11d): the server renders the line of the brand of
// the host without knowing the player, the odds come after hydration, and
// every screen holds to the tokens and to accessibility.

// AC-100001: the HTML read without running a script holds the events of the
// catalog, their markets and selections, the palette, the name and the
// footer of the brand of the host; no odds (DEC-100164).
for (const brand of brands) {
  test(`the HTML of ${brand.name} without scripts holds its line and its brand`, async ({ browser, request }) => {
    const context = await browser.newContext({ javaScriptEnabled: false });
    const page = await context.newPage();

    await page.goto(`${brand.url}/`);
    await expect(page.locator('html')).toHaveAttribute('data-theme', brand.theme);
    await expect(page.locator('header')).toContainText(brand.name);
    await expect(page.locator('footer')).toContainText('18+ · Играйте ответственно');
    await expect(page.locator('footer')).toContainText(`Оператор: ${brand.operator} · Лицензия ${brand.license}`);
    await expect(page.locator('[data-odds]')).toHaveCount(0);

    // The catalog of the site is up to SITE_CATALOG_TTL older than that of
    // BFF, and a match of the profile e2e lasts a minute: an event BFF has
    // just added, or has just forgotten, may not be on the site at this
    // moment. The event is taken again until the page and the catalog agree.
    await expect(async () => {
      const event = (await catalogEvents(request)).find((e) => (e.markets ?? []).length > 0);
      expect(event, 'the catalog has an event with markets').toBeDefined();
      await page.goto(`${brand.url}/event/${event?.event_id}`);
      const main = page.locator('main');
      await expect(main).toContainText(event?.home_team ?? '', { timeout: 500 });
      await expect(main).toContainText(event?.away_team ?? '', { timeout: 500 });
      await expect(main).toContainText(event?.league ?? '', { timeout: 500 });
      await expect(page.locator('main section[aria-label]').filter({ has: page.locator('h2') })).toHaveCount((event?.markets ?? []).length, { timeout: 500 });
      await expect(page.locator('main [data-selection]')).toHaveCount((event?.markets ?? []).reduce((n, m) => n + (m.selections ?? []).length, 0), { timeout: 500 });
    }).toPass({ timeout: 15_000 });
    await expect(page.locator('[data-odds]')).toHaveCount(0);
    await context.close();
  });

  test(`${brand.name} has its title, canonical, robots.txt and sitemap.xml`, async ({ page, request }) => {
    await page.goto(`${brand.url}/rules`);
    await expect(page).toHaveTitle(`Правила приёма ставок — ${brand.name}`);
    await expect(page.locator('link[rel="canonical"]')).toHaveAttribute('href', `${brand.url}/rules`);
    const robots = await (await request.get(`${brand.url}/robots.txt`)).text();
    expect(robots).toContain(`Sitemap: ${brand.url}/sitemap.xml`);
    for (const closed of ['/api/', '/ws', '/bets', '/signin', '/signup', '/profile', '/deposit']) {
      expect(robots.split('\n')).toContain(`Disallow: ${closed}`);
    }
    const sitemap = await (await request.get(`${brand.url}/sitemap.xml`)).text();
    expect(sitemap).toContain(`<loc>${brand.url}/</loc>`);
    expect(sitemap).toMatch(new RegExp(`<loc>${brand.url}/event/[0-9a-f-]{36}</loc>`));
    // Every address is on the domain of the brand, behind the proxy.
    const locs = [...sitemap.matchAll(/<loc>([^<]*)<\/loc>/g)].map((match) => match[1]);
    expect(locs.filter((loc) => !loc.startsWith(`${brand.url}/`))).toEqual([]);
  });

  // A path of no page and an event the catalog does not have are 404, in
  // the frame of the brand, closed to search engines.
  test(`${brand.name} answers 404 for a path of no page and an unknown event`, async ({ request }) => {
    for (const path of ['/no-such-page', `/event/${crypto.randomUUID()}`]) {
      const answer = await request.get(`${brand.url}${path}`);
      expect(answer.status(), path).toBe(404);
      const html = await answer.text();
      expect(html, path).toContain('<meta name="robots" content="noindex"/>');
      expect(html, path).toContain('18+ · Играйте ответственно');
    }
  });
}

// upcoming picks a prematch event at least 12 s from its start: the test
// reads it twice, up to 8 s for the page without scripts, and it must not go
// live meanwhile. Prematch lasts 15 s and a new event comes every 1.2 s.
async function upcoming(request: APIRequestContext): Promise<{ event: string; startsAt: string }> {
  let found: { event: string; startsAt: string } | undefined;
  await expect
    .poll(
      async () => {
        const last = (await catalogEvents(request))
          .filter((e) => (e.state === undefined || e.state === 'EVENT_STATE_PREMATCH') && e.starts_at !== undefined && Date.parse(e.starts_at) >= Date.now() + 12_000)
          .sort((a, b) => Date.parse(b.starts_at as string) - Date.parse(a.starts_at as string))[0];
        found = last === undefined ? undefined : { event: last.event_id, startsAt: last.starts_at as string };
        return found !== undefined;
      },
      { message: 'no event of the catalog starts in 12 s or later', timeout: 20_000, intervals: [500] },
    )
    .toBe(true);
  return found as { event: string; startsAt: string };
}

// DEC-100186: the server writes a start in UTC and says so; once hydrated,
// the page writes it in the zone of the browser, with the locale of the
// brand, without the mark, and in the same width.
test('a start is UTC without scripts and in the zone of the browser after hydration', async ({ browser, request }) => {
  const zone = 'Asia/Tokyo';
  const { startsAt } = await upcoming(request);
  const without = await browser.newContext({ javaScriptEnabled: false, timezoneId: zone });
  const plain = await without.newPage();
  const served = plain.locator(`main time[datetime="${startsAt}"]`).first();
  // The site keeps the catalog for a second: a page without scripts is
  // asked again until it has the event.
  await expect(async () => {
    await plain.goto(`${brandA}/`);
    await expect(served).toContainText('UTC', { timeout: 1000 });
  }).toPass({ timeout: 8_000 });
  const servedWidth = (await served.boundingBox())?.width;

  const hydrated = await browser.newContext({ timezoneId: zone });
  const page = await hydrated.newPage();
  await page.goto(`${brandA}/`);
  await page.locator('html[data-visitor]').waitFor({ state: 'attached' });
  const shown = page.locator(`main time[datetime="${startsAt}"]`).first();
  const at = new Date(startsAt);
  const day = new Intl.DateTimeFormat('en-IE', { day: '2-digit', month: '2-digit', timeZone: zone }).format(at);
  const time = new Intl.DateTimeFormat('en-IE', { hour: '2-digit', minute: '2-digit', timeZone: zone }).format(at);
  await expect(shown).toHaveText(`${day}${time}`);
  expect((await shown.boundingBox())?.width).toBe(servedWidth);
  await without.close();
  await hydrated.close();
});

// The same on the page of an event that has not started: its start, in
// the scoreboard, keeps its width when the browser writes it again.
test('the start on the page of an event keeps its width after hydration', async ({ browser, request }) => {
  const zone = 'Asia/Tokyo';
  const { event, startsAt } = await upcoming(request);
  const without = await browser.newContext({ javaScriptEnabled: false, timezoneId: zone });
  const plain = await without.newPage();
  const served = plain.locator(`main time[datetime="${startsAt}"]`).first();
  // The site keeps the catalog for a second: a page without scripts is
  // asked again until it has the event.
  await expect(async () => {
    await plain.goto(`${brandA}/event/${event}`);
    await expect(served).toContainText('UTC', { timeout: 1000 });
  }).toPass({ timeout: 8_000 });
  const servedWidth = (await served.boundingBox())?.width;

  const hydrated = await browser.newContext({ timezoneId: zone });
  const page = await hydrated.newPage();
  await page.goto(`${brandA}/event/${event}`);
  await page.locator('html[data-visitor]').waitFor({ state: 'attached' });
  const shown = page.locator(`main time[datetime="${startsAt}"]`).first();
  await expect(shown).not.toContainText('UTC');
  expect((await shown.boundingBox())?.width).toBe(servedWidth);
  await without.close();
  await hydrated.close();
});

// The page the server rendered is the page the browser takes over: React
// says nothing of a mismatch, nor of anything else. The browser's own word
// of an answer 401 to a guest is no message of the page.
test('hydration logs no error and no warning', async ({ page, request }) => {
  const event = (await catalogEvents(request))[0];
  const said: string[] = [];
  page.on('console', (message) => {
    if ((message.type() === 'error' || message.type() === 'warning') && !message.text().startsWith('Failed to load resource')) {
      said.push(`${message.type()}: ${message.text()}`);
    }
  });
  page.on('pageerror', (error) => said.push(`pageerror: ${error.message}`));
  for (const path of ['/', '/live', `/event/${event.event_id}`, '/bets', '/rules']) {
    await page.goto(`${brandA}${path}`);
    await page.locator('html[data-visitor]').waitFor({ state: 'attached' });
  }
  expect(said).toEqual([]);
});

test('a host of no brand is 404', async ({ request }) => {
  const port = new URL(brandA).port;
  expect((await request.get(`http://stranger.localhost:${port}/`)).status()).toBe(404);
});

// AC-100002: the server does not know the player: the answer to a request
// with the cookies of a session is the one without them, but the nonce.
test('the page with the cookies of a session is the page without them', async ({ page, browser, request }) => {
  const player = await signUp(request);
  try {
    await signInOnSite(page, player);
    expect((await page.context().cookies(brandA)).some((c) => c.name === '__Host-pb_access')).toBe(true);
    const guest = await browser.newContext();
    const withoutNonce = (html: string) => html.replace(/nonce="[^"]*"/g, 'nonce=""').replace(/'nonce-[^']*'/g, "'nonce-'");
    // The catalog in memory is read again every second: the two pages are
    // asked at once, and again when a read fell between them.
    let same = false;
    for (let attempt = 0; attempt < 5 && !same; attempt++) {
      const [signedIn, anonymous] = await Promise.all([page.request.get(`${brandA}/`), guest.request.get(`${brandA}/`)]);
      same = withoutNonce(await signedIn.text()) === withoutNonce(await anonymous.text());
    }
    expect(same, 'the page with the cookies differs from the page without them').toBe(true);
    await guest.close();
  } finally {
    await erase(request, player);
  }
});

// AC-100005: a guest gets the odds after hydration, by a ticket of a guest.
test('a guest sees the odds after hydration', async ({ page }) => {
  const ticket = page.waitForResponse((r) => r.url().endsWith('/api/realtime/guest-ticket') && r.status() === 200);
  await page.goto(`${brandA}/`);
  await ticket;
  await expect(page.locator('[data-odds]').first()).toHaveText(/^\d+\.\d{2,}$/, { timeout: 20_000 });
});

// The screens of the site, for axe and the size of the targets.
async function screens(request: Parameters<typeof catalogEvents>[0]): Promise<string[]> {
  const event = (await catalogEvents(request))[0];
  return ['/', '/live', `/event/${event.event_id}`, '/bets', '/signin', '/signup', '/profile', '/deposit', '/rules', '/responsible', '/no-such-page'];
}

// hydrated opens a screen and waits until it knows its visitor: its
// personal widgets have rendered then, but not what the screen reads for
// itself after it, as the forms of the profile. The page keeps its
// WebSocket open, so the network is never idle.
async function hydrated(page: Page, url: string): Promise<void> {
  await page.goto(url);
  await page.locator('html[data-visitor]').waitFor({ state: 'attached', timeout: 15_000 });
}

// AC-100012: on every screen in both palettes axe finds nothing serious or
// critical.
for (const brand of brands) {
  test(`axe finds nothing serious on the screens of ${brand.name}`, async ({ page, request }) => {
    test.setTimeout(120_000);
    for (const path of await screens(request)) {
      await hydrated(page, `${brand.url}${path}`);
      const result = await new AxeBuilder({ page }).analyze();
      const grave = result.violations.filter((v) => v.impact === 'serious' || v.impact === 'critical');
      expect(grave.map((v) => `${path}: ${v.id} ${v.nodes.map((n) => n.target.join(' ')).join(', ')}`)).toEqual([]);
      // MEC-WEB-UI, «Подвал»: every page of the site, once hydrated too.
      await expect(page.locator('footer'), path).toContainText('18+ · Играйте ответственно');
      await expect(page.locator('footer'), path).toContainText(`Оператор: ${brand.operator} · Лицензия ${brand.license}`);
    }
  });
}

// AC-100012: every interactive element is at least 44 × 44 px; a checkbox
// is measured by its label, which takes the press. A guest and a player see
// different headers and forms, so both are measured.
for (const visitor of ['guest', 'player'] as const) {
  test(`every interactive element is at least 44 × 44, for a ${visitor}`, async ({ page, request }) => {
    test.setTimeout(120_000);
    const player = visitor === 'player' ? await signUp(request) : undefined;
    try {
      if (player !== undefined) {
        await bearerOf(request, player);
        await signInOnSite(page, player);
      }
      for (const path of await screens(request)) {
        await hydrated(page, `${brandA}${path}`);
        await expect(page.locator('html')).toHaveAttribute('data-visitor', visitor);
        if (visitor === 'player' && path === '/profile') {
          await expect(page.getByLabel('Лимит на день, USD')).toBeVisible();
        }
        const small = await page.evaluate(() =>
          [...document.querySelectorAll('a[href], button, input, select, textarea, summary, [role="option"], [role="button"], [role="tab"], [tabindex]:not([tabindex="-1"])')]
            .map((element) => {
              const target = element.matches('input[type="checkbox"], input[type="radio"]') ? (element.closest('label') ?? element) : element;
              const box = target.getBoundingClientRect();
              return { what: target.outerHTML.slice(0, 80), width: box.width, height: box.height };
            })
            .filter((box) => box.width > 0 && box.height > 0 && (box.width < 44 || box.height < 44)),
        );
        expect(small, path).toEqual([]);
      }
    } finally {
      if (player !== undefined) {
        await erase(request, player);
      }
    }
  });
}

// AC-100012, MEC-WEB-UI «Доступность»: the focus is seen. Every element the
// keyboard reaches on the screens of a guest shows the ring of the design
// system: 2px, solid.
test('every element the keyboard reaches shows the focus ring', async ({ page, request }) => {
  test.setTimeout(120_000);
  for (const path of ['/', `/event/${(await catalogEvents(request))[0].event_id}`, '/signin', '/signup', '/rules']) {
    await hydrated(page, `${brandA}${path}`);
    let reached = 0;
    for (let press = 0; press < 25; press++) {
      await page.keyboard.press('Tab');
      const ring = await page.evaluate(() => {
        const element = document.activeElement;
        if (element === null || element === document.body) {
          return null;
        }
        const style = getComputedStyle(element);
        return { what: element.outerHTML.slice(0, 80), style: style.outlineStyle, width: style.outlineWidth };
      });
      if (ring !== null) {
        reached++;
        expect(ring, `${path}: ${ring.what}`).toMatchObject({ style: 'solid', width: '2px' });
      }
    }
    expect(reached, path).toBeGreaterThan(3);
  }
});

// MEC-WEB-UI, «Нет связи — так и сказано»: when realtime-service closes the
// connection, the line says so, and the page connects again with a new
// ticket after its pause.
test('a page that loses realtime-service shows the Notice and asks for a new ticket', async ({ page }) => {
  await page.routeWebSocket(/\/ws\?/, (ws) => ws.close({ code: 1001, reason: 'going away' }));
  let tickets = 0;
  page.on('request', (request) => {
    if (request.url().endsWith('/api/realtime/guest-ticket')) {
      tickets++;
    }
  });
  await page.goto(`${brandA}/`);
  await expect(page.getByRole('status').filter({ hasText: 'Связь с линией потеряна' })).toBeVisible({ timeout: 15_000 });
  await expect.poll(() => tickets, { timeout: 15_000 }).toBeGreaterThanOrEqual(2);
  await expect(page.locator('[data-odds]')).toHaveCount(0);
});
