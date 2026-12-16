import { createServer, request, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, test } from 'vitest';
import type { Site } from '../app/context.ts';
import { indexCatalog } from '../app/catalog.ts';
import type { BrandCache, Lookup } from './brands.ts';
import type { CatalogCache } from './catalog.ts';
import { readConfig } from './config.ts';
import { Metrics } from './metrics.ts';
import { routeOf, siteHandler, type Render } from './site.ts';

const brand = { brand_id: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', name: 'Brand A', theme: 'nord' };

type Seen = { request: Request; site: Site };
type Answer = { status: number; headers: Headers; text: () => Promise<string> };

let server: Server | undefined;
afterEach(() => {
  server?.close();
});

// start serves the handler of the site with fakes of the caches and of the
// render, and keeps what each render was given.
async function start(options: { lookup?: (domain: string) => Lookup; stale?: boolean; render?: Render; maxInFlight?: string } = {}) {
  const seen: Seen[] = [];
  const domains: string[] = [];
  const metrics = new Metrics(() => 0, () => 0);
  const brands = {
    lookup: async (domain: string) => {
      domains.push(domain);
      return options.lookup?.(domain) ?? (domain === 'brand-a.localhost' ? { kind: 'brand', brand } : { kind: 'none' });
    },
  } as unknown as BrandCache;
  const catalog = { current: () => (options.stale === true ? null : indexCatalog([])) } as unknown as CatalogCache;
  const render: Render =
    options.render ??
    (async (request, site) => {
      seen.push({ request, site });
      return new Response('<!DOCTYPE html><html></html>', { status: 200, headers: { 'Content-Type': 'text/html' } });
    });
  const files = new Map([['/assets/a-1.js', { body: Buffer.from('x'), type: 'text/javascript', immutable: true }]]);
  const config = readConfig({ SITE_MAX_IN_FLIGHT: options.maxInFlight ?? '128' });
  server = createServer(siteHandler({ config, metrics, brands, catalog, files, render }));
  await new Promise<void>((resolve) => server?.listen(0, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  // fetch never sends a Host of its own choice, so the requests go by
  // node:http.
  const get = (path: string, headers: Record<string, string> = {}, method = 'GET') =>
    new Promise<Answer>((resolve, reject) => {
      const sent = request(`${url}${path}`, { method, headers: { Host: 'brand-a.localhost:8000', ...headers }, agent: false }, (res) => {
        let body = '';
        res.on('data', (chunk) => (body += chunk));
        res.on('end', () => resolve({ status: res.statusCode ?? 0, headers: new Headers(res.headers as Record<string, string>), text: async () => body }));
      });
      sent.on('error', reject);
      sent.end();
    });
  return { get, seen, domains, metrics };
}

describe('the handler of the pages', () => {
  test('the brand is found by the host without its port, and the origin keeps the port', async () => {
    const site = await start();
    const answer = await site.get('/event/e1?x=1', { 'X-Forwarded-Proto': 'http' });
    expect(answer.status).toBe(200);
    expect(site.domains).toEqual(['brand-a.localhost']);
    expect(site.seen[0].site.brand).toEqual(brand);
    expect(site.seen[0].site.origin).toBe('http://brand-a.localhost:8000');
    expect(site.seen[0].request.url).toBe('http://brand-a.localhost:8000/event/e1?x=1');
  });

  test('behind web-proxy the origin is the host and port the browser sees, of the same domain only', async () => {
    const site = await start();
    await (await site.get('/', { Host: 'brand-a.localhost', 'X-Forwarded-Host': 'brand-a.localhost:8000' })).text();
    await (await site.get('/', { Host: 'brand-a.localhost', 'X-Forwarded-Host': 'evil.example:8000' })).text();
    expect(site.seen.map((seen) => seen.site.origin)).toEqual(['http://brand-a.localhost:8000', 'http://brand-a.localhost']);
  });

  test('the render never gets the cookies or the token of a player', async () => {
    const site = await start();
    await site.get('/', { Cookie: '__Host-pb_access=secret', Authorization: 'Bearer secret', Accept: 'text/html' });
    const headers = site.seen[0].request.headers;
    expect(headers.get('cookie')).toBeNull();
    expect(headers.get('authorization')).toBeNull();
    expect(headers.get('accept')).toBe('text/html');
  });

  test('a page has a CSP whose nonce is the one of its render, and the headers of MEC-WEB', async () => {
    const site = await start();
    const answer = await site.get('/');
    const nonce = site.seen[0].site.nonce;
    expect(nonce).toMatch(/^[A-Za-z0-9+/]{22}==$/);
    const csp = answer.headers.get('content-security-policy') ?? '';
    expect(csp).toContain(`script-src 'self' 'nonce-${nonce}'`);
    expect(csp).toContain("frame-ancestors 'none'");
    expect(csp).not.toContain('unsafe-inline');
    expect(answer.headers.get('referrer-policy')).toBe('same-origin');
    const again = await site.get('/');
    await again.text();
    expect(site.seen[1].site.nonce).not.toBe(nonce);
  });

  test.each([
    { host: 'stranger.localhost', status: 404 },
    { host: 'Brand A', status: 404 },
    { host: 'brand-a.localhost:8000:1', status: 404 },
  ])('the host $host is $status', async ({ host, status }) => {
    const site = await start();
    expect((await site.get('/', { Host: host })).status).toBe(status);
    expect(site.seen).toHaveLength(0);
  });

  test('without the settings of the brand or a fresh catalog a page is 503', async () => {
    expect((await (await start({ lookup: () => ({ kind: 'unavailable' }) })).get('/')).status).toBe(503);
    server?.close();
    expect((await (await start({ stale: true })).get('/')).status).toBe(503);
  });

  test('only GET and HEAD are served', async () => {
    const site = await start();
    const answer = await site.get('/', {}, 'POST');
    expect(answer.status).toBe(405);
    expect(answer.headers.get('allow')).toBe('GET, HEAD');
  });

  test('a file of the build comes from memory and is kept by the browser', async () => {
    const site = await start();
    const answer = await site.get('/assets/a-1.js');
    expect(await answer.text()).toBe('x');
    expect(answer.headers.get('cache-control')).toBe('public, max-age=31536000, immutable');
    expect(site.seen).toHaveLength(0);
  });

  // SITE_MAX_IN_FLIGHT renders run at once, not one fewer and not one more:
  // the next is 503 at once, and a render that ends — or fails — frees its
  // place.
  test.each([1, 3])('with SITE_MAX_IN_FLIGHT %i the render past it is 503 at once, and a place frees', async (limit) => {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    let started = 0;
    let allStarted: () => void = () => {};
    const full = new Promise<void>((resolve) => {
      allStarted = resolve;
    });
    let oneMore: () => void = () => {};
    const admitted = new Promise<string>((resolve) => {
      oneMore = () => resolve('a render past the limit started');
    });
    let failing = false;
    const site = await start({
      maxInFlight: String(limit),
      render: async () => {
        if (failing) {
          throw new Error('a render that fails');
        }
        started++;
        if (started === limit) {
          allStarted();
        } else if (started > limit) {
          oneMore();
        }
        await held;
        return new Response('ok');
      },
    });
    const first = Array.from({ length: limit }, () => site.get('/'));
    await full;
    expect(site.metrics.inFlight).toBe(limit);
    const over = site.get('/');
    expect(await Promise.race([over.then((answer) => answer.status), admitted])).toBe(503);
    expect(site.metrics.overloaded).toBe(1);
    release();
    await over;
    expect((await Promise.all(first)).map((answer) => answer.status)).toEqual(Array(limit).fill(200));
    expect(site.metrics.inFlight).toBe(0);
    failing = true;
    expect((await site.get('/')).status).toBe(500);
    expect(site.metrics.inFlight).toBe(0);
    failing = false;
    expect((await site.get('/')).status).toBe(200);
    expect(site.metrics.overloaded).toBe(1);
  });

  // MEC-PII: the cookies, the token and the query of a request never reach
  // the log of the site, whatever the request ends in.
  test('no log line of a request carries its cookies, token or query', async () => {
    const lines: string[] = [];
    const write = process.stdout.write.bind(process.stdout);
    process.stdout.write = ((chunk: string | Uint8Array, ...rest: unknown[]) => {
      lines.push(String(chunk));
      return (write as (...args: unknown[]) => boolean)(chunk, ...rest);
    }) as typeof process.stdout.write;
    try {
      const site = await start({
        lookup: (domain) => (domain === 'brand-b.localhost' ? { kind: 'unavailable' } : { kind: 'brand', brand }),
        render: async (request) => {
          if (new URL(request.url).pathname === '/boom') {
            throw new Error('a render that fails');
          }
          return new Response('oops', { status: 500 });
        },
      });
      const secrets = { Cookie: '__Host-pb_access=cookie-canary-7f3a; __Secure-pb_refresh=refresh-canary-7f3a', Authorization: 'Bearer token-canary-7f3a' };
      expect((await site.get('/boom?ticket=query-canary-7f3a', secrets)).status).toBe(500);
      expect((await site.get('/?ticket=query-canary-7f3a', secrets)).status).toBe(500);
      expect((await site.get('/?ticket=query-canary-7f3a', { ...secrets, Host: 'brand-b.localhost' })).status).toBe(503);
    } finally {
      process.stdout.write = write;
    }
    expect(lines.join('')).toContain('a page failed');
    expect(lines.join('')).not.toMatch(/canary-7f3a/);
  });
});

test.each([
  { path: '/', route: 'line' },
  { path: '/_root.data', route: 'line.data' },
  { path: '/event/0193e0a0-0000-7000-8000-000000000001', route: 'event' },
  { path: '/event/x.data', route: 'event.data' },
  { path: '/robots.txt', route: 'robots.txt' },
  { path: '/anything/else', route: 'other' },
])('the route of $path is $route', ({ path, route }) => {
  expect(routeOf(path)).toBe(route);
});
