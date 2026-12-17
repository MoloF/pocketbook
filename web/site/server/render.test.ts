// The pages as the server renders them (AC-100001, AC-100012, DEC-100164):
// the build of the site is made first, as `make load` makes it, and its
// render is called the way server/site.ts calls it, with a brand and a
// catalog whose texts try to break out of the HTML. What a browser without
// scripts and a search engine get is checked here, on every screen: the
// texts escaped, every script under the nonce of the CSP, the palette, the
// footer, the title and canonical of the page, no odds; robots.txt and
// sitemap.xml of the brand.

import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import type { CatalogEvent } from '@pocketbook/ui/catalog';
import { beforeAll, describe, expect, test } from 'vitest';
import type { Site } from '../app/context.ts';
import { indexCatalog } from '../app/catalog.ts';

const siteDir = new URL('..', import.meta.url).pathname;

type Render = (request: Request, site: Site) => Promise<Response>;
let render: Render;

beforeAll(async () => {
  execFileSync(join(siteDir, 'node_modules', '.bin', 'react-router'), ['build'], { cwd: siteDir, stdio: 'pipe' });
  ({ render } = (await import(`${pathToFileURL(join(siteDir, 'build', 'server', 'index.js')).href}?at=${Date.now()}`)) as { render: Render });
}, 120_000);

// Texts of a brand and of a catalog that would run a script if a page
// wrote them as HTML.
const brand = {
  brand_id: 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
  name: '</title><script>alert("name")</script>',
  theme: 'solar',
  locale: 'ru-RU',
  operator: '<img src=x onerror=alert("operator")>',
  license: '"><svg onload=alert("license")>',
  currencies: [{ currency: 'EUR', decimals: 2, stake_min: '1', stake_max: '1000', enabled: true, is_default: true }],
};

const prematch: CatalogEvent = {
  event_id: '0193e0a0-0000-7000-8000-00000000000a',
  sport: 'football',
  league: '</script><script>alert("league")</script>',
  home_team: '<script>alert("home")</script>',
  away_team: 'Away & Co "Quoted"',
  starts_at: '2026-12-16T18:30:00Z',
  markets: [
    {
      market_id: 'm-result',
      kind: 'match_result',
      selections: [
        { selection_id: 's-home', kind: 'home' },
        { selection_id: 's-draw', kind: 'draw' },
        { selection_id: 's-away', kind: 'away' },
      ],
    },
    {
      market_id: 'm-total',
      kind: 'total',
      parameter: '2.5',
      selections: [
        { selection_id: 's-over', kind: 'over', parameter: '2.5' },
        { selection_id: 's-under', kind: 'under', parameter: '2.5' },
      ],
    },
  ],
};

const live: CatalogEvent = {
  event_id: '0193e0a0-0000-7000-8000-00000000000b',
  sport: 'football',
  league: 'League B',
  home_team: 'Home B',
  away_team: 'Away B',
  starts_at: '2026-12-16T17:00:00Z',
  state: 'EVENT_STATE_LIVE',
  minute: 37,
  home_score: 1,
  markets: [{ market_id: 'm-live', kind: 'match_result', selections: [{ selection_id: 's-live-home', kind: 'home' }] }],
};

const origin = 'http://brand-b.localhost:8000';
const nonce = 'bm9uY2Utb2YtdGhlLXRlc3Q=';

async function page(path: string): Promise<{ status: number; headers: Headers; html: string }> {
  const response = await render(new Request(`${origin}${path}`, { headers: { Accept: 'text/html' } }), {
    brand,
    catalog: indexCatalog([prematch, live]),
    nonce,
    origin,
    demoDeposits: true,
    renderTimeout: 5000,
  });
  return { status: response.status, headers: response.headers, html: await response.text() };
}

// The screens of the site and what each is, for its title and canonical.
const screens = [
  { path: '/', status: 200, title: 'Линия' },
  { path: '/live', status: 200, title: 'Live' },
  { path: `/event/${prematch.event_id}`, status: 200, title: null },
  { path: '/bets', status: 200, title: 'Мои ставки' },
  { path: '/signin', status: 200, title: 'Вход' },
  { path: '/signup', status: 200, title: 'Регистрация' },
  { path: '/profile', status: 200, title: 'Профиль' },
  { path: '/deposit', status: 200, title: 'Пополнение' },
  { path: '/rules', status: 200, title: 'Правила приёма ставок' },
  { path: '/responsible', status: 200, title: 'Ответственная игра' },
  { path: '/event/0193e0a0-0000-7000-8000-0000000000ff', status: 404, title: 'Страница не найдена' },
  { path: '/no-such-page', status: 404, title: 'Страница не найдена' },
];

// A text as React writes it into HTML.
const escape = (text: string) => text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#x27;');

describe('the pages the server renders', () => {
  test.each(screens)('$path: escaped, under the nonce, with the brand and its footer, no odds', async ({ path, status }) => {
    const { status: got, headers, html } = await page(path);
    expect(got).toBe(status);
    expect(headers.get('content-type')).toBe('text/html; charset=utf-8');
    expect(headers.get('cache-control')).toBe('no-store');

    // No text of the brand or the catalog became markup: not in the page,
    // not in the data of hydration.
    for (const markup of ['<script>alert', '</script><script>', '<img src=x', '<svg onload', '</title><script>']) {
      expect(html).not.toContain(markup);
    }
    // Every script runs under the nonce of the CSP, and there are scripts:
    // the page hydrates.
    const scripts = html.match(/<script\b[^>]*>/g) ?? [];
    expect(scripts.length).toBeGreaterThan(0);
    expect(scripts.filter((tag) => !tag.includes(`nonce="${nonce}"`))).toEqual([]);

    expect(html).toMatch(/<html lang="ru" data-theme="solar">/);
    const footer = /<footer\b[^>]*>([\s\S]*?)<\/footer>/.exec(html)?.[1] ?? '';
    expect(footer).toContain('18+ · Играйте ответственно');
    expect(footer).toContain(`Оператор: ${escape(brand.operator)}`);
    expect(footer).toContain(`Лицензия ${escape(brand.license)}`);
    // DEC-100164: the odds come after hydration, never in the HTML.
    expect(html).not.toContain('data-odds');
  });

  test.each(screens.filter((screen) => screen.title !== null))('$path has its own title and canonical on the domain of the brand', async ({ path, status, title }) => {
    const { html } = await page(path);
    const titles = html.match(/<title>([\s\S]*?)<\/title>/g) ?? [];
    expect(titles).toHaveLength(1);
    if (status === 200) {
      expect(titles[0]).toBe(`<title>${title} — ${escape(brand.name)}</title>`);
      expect(html).toContain(`<link rel="canonical" href="${origin}${path}"/>`);
    } else {
      expect(titles[0]).toContain(title);
      expect(html).toMatch(/<meta name="robots" content="noindex"\/>/);
    }
  });

  test('the page of an event holds its teams, league, markets and selections, escaped', async () => {
    const { html } = await page(`/event/${prematch.event_id}`);
    expect(html).toContain(escape(prematch.home_team ?? ''));
    expect(html).toContain(escape(prematch.away_team ?? ''));
    expect(html).toContain(escape(prematch.league ?? ''));
    expect(html).toContain(`<link rel="canonical" href="${origin}/event/${prematch.event_id}"/>`);
    expect(html.match(/data-selection="/g)).toHaveLength(5);
  });

  test('the line holds every event of the catalog, prematch and live', async () => {
    const { html } = await page('/');
    expect(html).toContain(escape(prematch.home_team ?? ''));
    expect(html).toContain('Home B');
    expect(html).toContain(`href="/event/${live.event_id}"`);
  });

  test('robots.txt of the brand opens the line and closes the API and the pages of the player', async () => {
    const response = await render(new Request(`${origin}/robots.txt`), {
      brand,
      catalog: indexCatalog([prematch, live]),
      nonce,
      origin,
      demoDeposits: true,
      renderTimeout: 5000,
    });
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('text/plain; charset=utf-8');
    expect((await response.text()).split('\n')).toEqual([
      'User-agent: *',
      'Disallow: /api/',
      'Disallow: /ws',
      'Disallow: /bets',
      'Disallow: /signin',
      'Disallow: /signup',
      'Disallow: /profile',
      'Disallow: /deposit',
      'Allow: /',
      `Sitemap: ${origin}/sitemap.xml`,
      '',
    ]);
  });

  test('sitemap.xml of the brand lists its pages and every event, on its domain only', async () => {
    const response = await render(new Request(`${origin}/sitemap.xml`), {
      brand,
      catalog: indexCatalog([prematch, live]),
      nonce,
      origin,
      demoDeposits: true,
      renderTimeout: 5000,
    });
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('application/xml; charset=utf-8');
    const locs = [...(await response.text()).matchAll(/<loc>([^<]*)<\/loc>/g)].map((match) => match[1]);
    expect(locs.sort()).toEqual(
      ['/', '/live', '/rules', '/responsible', `/event/${prematch.event_id}`, `/event/${live.event_id}`].map((path) => `${origin}${path}`).sort(),
    );
  });
});
