import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, test } from 'vitest';
import { BrandCache } from './brands.ts';
import { CatalogCache } from './catalog.ts';
import { newTrace } from './trace.ts';

// A fake BFF that answers from a function of the path and counts its calls;
// status 0 never answers.
let server: Server | undefined;
async function fakeBff(answer: (path: string) => { status: number; body?: unknown }): Promise<{ url: string; calls: string[]; headers: string[] }> {
  const calls: string[] = [];
  const headers: string[] = [];
  server = createServer((req, res) => {
    calls.push(req.url ?? '');
    headers.push(String(req.headers.traceparent));
    const { status, body } = answer(req.url ?? '');
    if (status === 0) {
      return;
    }
    res.writeHead(status, { 'Content-Type': 'application/json' }).end(body === undefined ? '' : JSON.stringify(body));
  });
  await new Promise<void>((resolve) => server?.listen(0, '127.0.0.1', resolve));
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, calls, headers };
}

afterEach(() => {
  server?.closeAllConnections();
  server?.close();
});

const brand = { brand_id: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', name: 'Brand A', theme: 'nord' };

describe('the brands in memory', () => {
  test('a domain is asked once per SITE_BRAND_TTL, with the trace of the request', async () => {
    const bff = await fakeBff(() => ({ status: 200, body: brand }));
    let now = 0;
    const brands = new BrandCache(bff.url, 1000, 60_000, () => now);
    expect(await brands.lookup('brand-a.localhost', newTrace())).toEqual({ kind: 'brand', brand });
    now = 59_999;
    await brands.lookup('brand-a.localhost', newTrace());
    expect(bff.calls).toEqual(['/brands/by-domain/brand-a.localhost']);
    now = 60_000;
    await brands.lookup('brand-a.localhost', newTrace());
    expect(bff.calls).toHaveLength(2);
    expect(bff.headers[0]).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
  });

  test('a domain of no brand is remembered too, and requests at once share one call', async () => {
    const bff = await fakeBff(() => ({ status: 404, body: { code: 'NOT_FOUND' } }));
    const brands = new BrandCache(bff.url, 1000, 60_000);
    const answers = await Promise.all([1, 2, 3].map(() => brands.lookup('stranger.localhost', newTrace())));
    await brands.lookup('stranger.localhost', newTrace());
    expect(answers).toEqual([{ kind: 'none' }, { kind: 'none' }, { kind: 'none' }]);
    expect(bff.calls).toHaveLength(1);
  });

  test('BFF that fails keeps the settings read before, and without them the brand is unavailable', async () => {
    let status = 200;
    const bff = await fakeBff(() => ({ status, body: brand }));
    let now = 0;
    const brands = new BrandCache(bff.url, 1000, 1000, () => now);
    await brands.lookup('brand-a.localhost', newTrace());
    status = 503;
    now = 5000;
    expect(await brands.lookup('brand-a.localhost', newTrace())).toEqual({ kind: 'brand', brand });
    expect(await brands.lookup('brand-b.localhost', newTrace())).toEqual({ kind: 'unavailable' });
  });

  // A flood of stranger hosts never pushes a brand out of memory: the
  // brands are kept apart from the domains of no brand, at most 10
  // strangers a second are asked of BFF — the rest are 503 at once —, and
  // at most 1000 domains of no brand are remembered, the oldest going first.
  test('a flood of stranger hosts keeps the brands, asks 10 strangers a second and remembers 1000', async () => {
    const bff = await fakeBff((path) => (path === '/brands/by-domain/brand-a.localhost' ? { status: 200, body: brand } : { status: 404 }));
    // The brand is found a second before the flood: a domain the cache has
    // not seen yet counts among the 10 of its second, whatever it is.
    let now = -1000;
    const brands = new BrandCache(bff.url, 1000, 10_000_000, () => now);
    const inside = brands as unknown as { brands: Map<string, unknown>; misses: Map<string, number>; pending: Map<string, unknown> };
    expect(await brands.lookup('brand-a.localhost', newTrace())).toEqual({ kind: 'brand', brand });
    const answers: string[] = [];
    for (let second = 0; second < 150; second++) {
      now = second * 1000;
      const wave = await Promise.all(Array.from({ length: 20 }, (_, i) => brands.lookup(`stranger-${second}-${i}.localhost`, newTrace())));
      answers.push(...wave.map((answer) => answer.kind));
    }
    expect(bff.calls.filter((call) => call.includes('stranger'))).toHaveLength(150 * 10);
    expect(answers.filter((kind) => kind === 'none')).toHaveLength(150 * 10);
    expect(answers.filter((kind) => kind === 'unavailable')).toHaveLength(150 * 10);
    expect(inside.misses.size).toBe(1000);
    expect(inside.misses.has('stranger-0-0.localhost')).toBe(false);
    expect(inside.pending.size).toBe(0);
    expect(inside.brands.size).toBe(1);
    expect(await brands.lookup('brand-a.localhost', newTrace())).toEqual({ kind: 'brand', brand });
    expect(bff.calls.filter((call) => call.includes('brand-a'))).toHaveLength(1);
  });

  // A real brand seen for the first time in a flood of junk: its first
  // request may find the budget of its second spent, its next one is asked
  // whatever the budget, and from then on it is a brand in memory.
  test('a brand first seen in a flood is asked on its next request, whatever the budget', async () => {
    const bff = await fakeBff((path) => (path === '/brands/by-domain/brand-b.localhost' ? { status: 200, body: brand } : { status: 404 }));
    const now = 0;
    const brands = new BrandCache(bff.url, 1000, 60_000, () => now);
    await Promise.all(Array.from({ length: 20 }, (_, i) => brands.lookup(`junk-${i}.localhost`, newTrace())));
    expect(await brands.lookup('brand-b.localhost', newTrace())).toEqual({ kind: 'unavailable' });
    expect(await brands.lookup('brand-b.localhost', newTrace())).toEqual({ kind: 'brand', brand });
    expect(await brands.lookup('junk-0.localhost', newTrace())).toEqual({ kind: 'none' });
    expect(await brands.lookup('junk-100.localhost', newTrace())).toEqual({ kind: 'unavailable' });
  });

  // Junk sent twice gets no more of BFF: the domains refused once have a
  // budget of their own, ten a second as well.
  test('stranger hosts sent twice each cost BFF ten calls a second and ten more', async () => {
    const bff = await fakeBff(() => ({ status: 404 }));
    let now = 0;
    const brands = new BrandCache(bff.url, 1000, 60_000, () => now);
    for (let second = 0; second < 5; second++) {
      now = second * 1000;
      const hosts = Array.from({ length: 50 }, (_, i) => `junk-${second}-${i}.localhost`);
      await Promise.all(hosts.map((host) => brands.lookup(host, newTrace())));
      await Promise.all(hosts.map((host) => brands.lookup(host, newTrace())));
    }
    expect(bff.calls).toHaveLength(5 * 20);
  });

  // SITE_BFF_TIMEOUT bounds a call that BFF never answers: the page is 503,
  // not a request that hangs.
  test('a BFF that never answers is given up after SITE_BFF_TIMEOUT', async () => {
    const bff = await fakeBff(() => ({ status: 0 }));
    const brands = new BrandCache(bff.url, 200, 60_000);
    const started = performance.now();
    expect(await brands.lookup('brand-a.localhost', newTrace())).toEqual({ kind: 'unavailable' });
    const catalog = new CatalogCache(bff.url, 200, 1000, 30_000);
    await catalog.read();
    expect(catalog.current()).toBeNull();
    expect(performance.now() - started).toBeLessThan(3000);
  }, 10_000);
});

describe('the catalog in memory', () => {
  const events = [{ event_id: 'e1', home_team: 'A', away_team: 'B', starts_at: '2026-12-16T10:00:00Z' }, { event_id: 'e2' }];

  test('pages render from the last catalog until it is older than SITE_CATALOG_MAX_STALE', async () => {
    let status = 200;
    const bff = await fakeBff(() => ({ status, body: { events } }));
    let now = 1000;
    const catalog = new CatalogCache(bff.url, 1000, 1000, 30_000, () => now);
    expect(catalog.current()).toBeNull();
    expect(catalog.ageSeconds()).toBe(-1);
    await catalog.read();
    // An event the feed has not described yet is left out.
    expect(catalog.current()?.events.map((e) => e.event_id)).toEqual(['e1']);
    status = 503;
    now += 30_000;
    await catalog.read();
    expect(catalog.current()).not.toBeNull();
    expect(catalog.ageSeconds()).toBe(30);
    now += 1;
    expect(catalog.current()).toBeNull();
  });

  // The pages read the memory only: however often they ask, the calls to
  // BFF come one per SITE_CATALOG_TTL, never sooner.
  test('the loop reads the catalog once per SITE_CATALOG_TTL, whatever the traffic', async () => {
    const at: number[] = [];
    const bff = await fakeBff(() => {
      at.push(performance.now());
      return { status: 200, body: { events } };
    });
    const catalog = new CatalogCache(bff.url, 1000, 100, 30_000);
    catalog.start();
    const reads = setInterval(() => {
      for (let i = 0; i < 50; i++) {
        catalog.current();
      }
    }, 5);
    await expect.poll(() => at.length, { timeout: 5000 }).toBeGreaterThanOrEqual(4);
    catalog.stop();
    clearInterval(reads);
    const gaps = at.slice(1).map((t, i) => t - at[i]);
    // A timer of Node may fire a millisecond early.
    expect(Math.min(...gaps)).toBeGreaterThanOrEqual(98);
  });
});
