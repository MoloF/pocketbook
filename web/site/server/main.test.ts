// The server of the site as a process (server/main.ts): its /healthz, its
// stop on SIGTERM, its log and the mode its start script gives it, with a
// fake BFF and a fake build. The files of the server are copied as they are
// into a directory of their own beside a build/ whose render answers by the
// path, so the test needs no build of the pages: /slow waits for a call to
// BFF the test holds, /boom fails.

import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createServer, request, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, test } from 'vitest';

const site = new URL('..', import.meta.url).pathname;
const brand = { brand_id: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', name: 'Brand A', theme: 'nord' };
const event = { event_id: '0193e0a0-0000-7000-8000-000000000001', home_team: 'A', away_team: 'B', starts_at: '2026-12-16T10:00:00Z' };

const fakeRender = `
export async function render(request, site) {
  const path = new URL(request.url).pathname;
  if (path === '/slow') {
    await fetch(process.env.SITE_BFF_URL + '/hold');
    return new Response('done');
  }
  if (path === '/boom') {
    throw new Error('a render that fails');
  }
  return new Response('<p>' + site.brand.name + '</p>', { headers: { 'Content-Type': 'text/html' } });
}
`;

// A copy of the server with the fake build beside it.
function serverCopy(): string {
  const dir = mkdtempSync(join(tmpdir(), 'site-main-'));
  writeFileSync(join(dir, 'package.json'), '{"type":"module"}');
  const notTest = (path: string) => !/\.test\.tsx?$/.test(path);
  cpSync(join(site, 'server'), join(dir, 'server'), { recursive: true, filter: notTest });
  cpSync(join(site, 'app'), join(dir, 'app'), { recursive: true, filter: notTest });
  // The pages share their strings with the back-office through @pocketbook/ui.
  symlinkSync(join(site, 'node_modules'), join(dir, 'node_modules'), 'dir');
  mkdirSync(join(dir, 'build', 'server'), { recursive: true });
  mkdirSync(join(dir, 'build', 'client'), { recursive: true });
  writeFileSync(join(dir, 'build', 'server', 'index.js'), fakeRender);
  return dir;
}

// The fake BFF: the catalog, held while catalogHeld; the brand A; and
// /hold, which answers when the test releases it.
type Bff = { url: string; server: Server; catalogHeld: boolean; holds: ServerResponse[]; holdSeen: Promise<void> };

async function fakeBff(): Promise<Bff> {
  let seen: () => void = () => {};
  const bff: Bff = {
    url: '',
    server: createServer(),
    catalogHeld: false,
    holds: [],
    holdSeen: new Promise<void>((resolve) => {
      seen = resolve;
    }),
  };
  bff.server.on('request', (req: IncomingMessage, res: ServerResponse) => {
    if (req.url === '/hold') {
      bff.holds.push(res);
      seen();
    } else if (req.url === '/catalog/events') {
      if (!bff.catalogHeld) {
        res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({ events: [event] }));
      }
    } else if (req.url === '/brands/by-domain/brand-a.localhost') {
      res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(brand));
    } else {
      res.writeHead(404, { 'Content-Type': 'application/json' }).end('{"code":"NOT_FOUND"}');
    }
  });
  await new Promise<void>((resolve) => bff.server.listen(0, '127.0.0.1', resolve));
  bff.url = `http://127.0.0.1:${(bff.server.address() as AddressInfo).port}`;
  return bff;
}

async function freePort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve) => probe.listen(0, '127.0.0.1', resolve));
  const { port } = probe.address() as AddressInfo;
  await new Promise((resolve) => probe.close(resolve));
  return port;
}

type Started = { child: ChildProcess; pages: number; admin: number; output: () => string; exited: Promise<number | null> };

const cleanups: (() => void)[] = [];
afterEach(() => {
  cleanups.splice(0).forEach((cleanup) => cleanup());
});

async function startSite(bff: Bff, env: Record<string, string> = {}): Promise<Started> {
  const dir = serverCopy();
  const [pages, admin] = [await freePort(), await freePort()];
  const child = spawn(process.execPath, ['--max-old-space-size=256', join(dir, 'server', 'main.ts')], {
    env: {
      PATH: process.env.PATH ?? '',
      SITE_HTTP_ADDR: `127.0.0.1:${pages}`,
      SITE_ADMIN_ADDR: `127.0.0.1:${admin}`,
      SITE_BFF_URL: bff.url,
      SITE_BFF_TIMEOUT: '300ms',
      SITE_CATALOG_TTL: '100ms',
      ...env,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout?.on('data', (chunk) => (output += chunk));
  child.stderr?.on('data', (chunk) => (output += chunk));
  const exited = new Promise<number | null>((resolve) => child.on('exit', (code) => resolve(code)));
  cleanups.push(() => {
    child.kill('SIGKILL');
    bff.holds.forEach((res) => res.destroy());
    bff.server.closeAllConnections();
    bff.server.close();
    rmSync(dir, { recursive: true, force: true });
  });
  return { child, pages, admin, output: () => output, exited };
}

type Got = { status: number; body: string };

// get asks the server with a Host of its own; a connection it refuses or
// cuts is status 0, with the error as the body.
function get(port: number, path: string, headers: Record<string, string> = {}): Promise<Got> {
  return new Promise((resolve) => {
    const sent = request({ host: '127.0.0.1', port, path, headers: { Host: 'brand-a.localhost', ...headers }, agent: false }, (res) => {
      let body = '';
      res.on('data', (chunk) => (body += chunk));
      res.on('end', () => resolve({ status: res.statusCode ?? 0, body }));
      res.on('error', (error) => resolve({ status: 0, body: String(error) }));
    });
    sent.on('error', (error) => resolve({ status: 0, body: String(error) }));
    sent.end();
  });
}

describe('the server of the site as a process', () => {
  // MEC-WEB: /healthz says whether there is a catalog to render from. Before
  // the first read a page would be 503, so the health is 503 too.
  test('/healthz is 503 until the first catalog is read, then 200', async () => {
    const bff = await fakeBff();
    bff.catalogHeld = true;
    const s = await startSite(bff);
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).not.toBe(0);
    expect(await get(s.admin, '/healthz')).toEqual({ status: 503, body: 'no catalog' });
    expect((await get(s.pages, '/')).status).toBe(503);
    bff.catalogHeld = false;
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).toBe(200);
    expect(await get(s.pages, '/')).toEqual({ status: 200, body: '<p>Brand A</p>' });
  }, 30_000);

  // MEC-WEB: on SIGTERM the server takes no new request, and the ones begun
  // finish within SITE_SHUTDOWN_TIMEOUT; then the process exits 0.
  test('SIGTERM takes no new request and lets a request begun finish', async () => {
    const bff = await fakeBff();
    const s = await startSite(bff, { SITE_SHUTDOWN_TIMEOUT: '10s' });
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).toBe(200);
    const slow = get(s.pages, '/slow');
    await bff.holdSeen;
    s.child.kill('SIGTERM');
    await expect.poll(async () => (await get(s.pages, '/')).body, { timeout: 10_000 }).toMatch(/ECONNREFUSED/);
    expect(s.child.exitCode).toBeNull();
    bff.holds.forEach((res) => res.writeHead(200).end('{}'));
    expect(await slow).toEqual({ status: 200, body: 'done' });
    expect(await s.exited).toBe(0);
    expect(s.output()).toContain('"msg":"the site has stopped"');
  }, 30_000);

  test('SIGTERM cuts a request that outlives SITE_SHUTDOWN_TIMEOUT, and the process exits', async () => {
    const bff = await fakeBff();
    const s = await startSite(bff, { SITE_SHUTDOWN_TIMEOUT: '500ms' });
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).toBe(200);
    const slow = get(s.pages, '/slow');
    await bff.holdSeen;
    const stopped = performance.now();
    s.child.kill('SIGTERM');
    expect(await s.exited).toBe(0);
    const took = performance.now() - stopped;
    expect(took).toBeGreaterThanOrEqual(450);
    expect(took).toBeLessThan(5000);
    expect((await slow).status).toBe(0);
  }, 30_000);

  // MEC-PII: the log of the site never holds the cookies, the token or the
  // query of a request, whatever the request ends in.
  test('the log of the process holds no cookie, token or query of a request', async () => {
    const bff = await fakeBff();
    const s = await startSite(bff);
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).toBe(200);
    const secrets = { Cookie: '__Host-pb_access=cookie-canary-91c2; __Secure-pb_refresh=refresh-canary-91c2', Authorization: 'Bearer token-canary-91c2' };
    expect((await get(s.pages, '/?ticket=query-canary-91c2', secrets)).status).toBe(200);
    expect((await get(s.pages, '/boom?ticket=query-canary-91c2', secrets)).status).toBe(500);
    expect((await get(s.pages, '/?ticket=query-canary-91c2', { ...secrets, Host: 'stranger.localhost' })).status).toBe(404);
    expect((await get(s.pages, '/', { ...secrets, Host: 'brand-a.localhost', 'Content-Length': '0' })).status).toBe(200);
    s.child.kill('SIGTERM');
    expect(await s.exited).toBe(0);
    const lines = s.output().trim().split('\n');
    expect(lines.find((line) => line.includes('"msg":"a page failed"'))).toMatch(/"trace_id":"[0-9a-f]{32}"/);
    expect(s.output()).not.toMatch(/canary-91c2/);
  }, 30_000);

  // React's packages pick their production or development build by NODE_ENV
  // when the server imports them, so the start script sets it. pnpm runs a
  // script by sh -c; the main.ts here only prints the mode it was given.
  test('the start script runs main.ts with NODE_ENV=production', () => {
    const dir = mkdtempSync(join(tmpdir(), 'site-start-'));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    mkdirSync(join(dir, 'server'));
    writeFileSync(join(dir, 'server', 'main.ts'), 'process.stdout.write(String(process.env.NODE_ENV));');
    const { scripts } = JSON.parse(readFileSync(join(site, 'package.json'), 'utf8')) as { scripts: { start: string } };
    const mode = execFileSync('/bin/sh', ['-c', scripts.start], { cwd: dir, env: { PATH: process.env.PATH ?? '' }, encoding: 'utf8', timeout: 10_000 });
    expect(mode).toBe('production');
  });
});

// preload writes a module that the process of the site imports first, by
// NODE_OPTIONS, and returns the option.
function preload(code: string): string {
  const dir = mkdtempSync(join(tmpdir(), 'site-preload-'));
  const file = join(dir, 'preload.mjs');
  writeFileSync(file, code);
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return `--import=${pathToFileURL(file).href}`;
}

describe('what the process of the site does around its pages', () => {
  // AC-100002: the server reaches BFF and nothing else — no store, no
  // service of the core; telemetry, when configured, is the only other
  // address, and none is configured here. Every connection the process
  // opens is told by the channel net.client.socket of Node.
  test('the server opens connections to BFF only', async () => {
    const log = join(mkdtempSync(join(tmpdir(), 'site-connections-')), 'connections.txt');
    const bff = await fakeBff();
    const s = await startSite(bff, {
      NODE_OPTIONS: preload(`
        import { subscribe } from 'node:diagnostics_channel';
        import { appendFileSync } from 'node:fs';
        // A connection that is made, and one that is tried and refused.
        subscribe('net.client.socket', ({ socket }) => {
          socket.once('connect', () => appendFileSync(${JSON.stringify(log)}, socket.remoteAddress + ':' + socket.remotePort + '\\n'));
          socket.once('error', (error) => appendFileSync(${JSON.stringify(log)}, error.address + ':' + error.port + '\\n'));
        });
      `),
    });
    await expect.poll(async () => (await get(s.admin, '/healthz')).status, { timeout: 10_000 }).toBe(200);
    expect((await get(s.pages, '/')).status).toBe(200);
    expect((await get(s.pages, '/', { Host: 'stranger.localhost' })).status).toBe(404);
    await expect.poll(() => readFileSync(log, 'utf8').split('\n').filter(Boolean).length, { timeout: 10_000 }).toBeGreaterThan(0);
    const bffAt = new URL(bff.url).host;
    expect(new Set(readFileSync(log, 'utf8').split('\n').filter(Boolean))).toEqual(new Set([bffAt]));
  }, 30_000);

  // AC-100013: main.ts starts the watchdog. A loop kept busy past
  // SITE_WATCHDOG_STALL in the running server gives its line and its count.
  test('a stall of the loop of the running server is told by its watchdog', async () => {
    const bff = await fakeBff();
    const s = await startSite(bff, {
      SITE_WATCHDOG_STALL: '1s',
      // NODE_OPTIONS reaches the thread of the watchdog too: the loop of
      // the main thread alone is kept busy.
      NODE_OPTIONS: preload(`
        import { isMainThread } from 'node:worker_threads';
        if (isMainThread) {
          setTimeout(() => {
            const end = Date.now() + 2500;
            while (Date.now() < end) {
              // The loop is kept busy.
            }
          }, 1500).unref();
        }
      `),
    });
    await expect.poll(() => s.output(), { timeout: 15_000 }).toContain('"msg":"the event loop has stalled"');
    await expect.poll(async () => (await get(s.admin, '/metrics')).body, { timeout: 10_000 }).toMatch(/^web_watchdog_stalls_total 1$/m);
  }, 30_000);
});
