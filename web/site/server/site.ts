// The handler of the pages of the site (MEC-WEB, «Сервер сайта»): the files
// of the build from memory, then a page of the brand of the host, rendered
// by React Router from the catalog in memory. Before a render it checks, in
// this order: the method, the limit of renders at once, the host, the brand
// of the host and the age of the catalog. Every answer says where it may
// be framed and what it may refer to; a page gets a CSP whose nonce lets
// only its own scripts run.

import { randomBytes } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { ReadableStream } from 'node:stream/web';
import type { Site } from '../app/context.ts';
import { ru } from '../app/i18n/ru.ts';
import type { BrandCache } from './brands.ts';
import type { CatalogCache } from './catalog.ts';
import type { Config } from './config.ts';
import { log } from './log.ts';
import type { Metrics } from './metrics.ts';
import type { StaticFile } from './static.ts';
import { newTrace, type Trace } from './trace.ts';

export type Render = (request: Request, site: Site) => Promise<Response>;

export type SiteDeps = {
  config: Config;
  metrics: Metrics;
  brands: BrandCache;
  catalog: CatalogCache;
  files: Map<string, StaticFile>;
  render: Render;
};

// A host is a domain of letters, digits, dots and hyphens, with or without
// a port; the brand is found by the domain alone.
const hostPattern = /^([a-z0-9.-]{1,253})(:\d{1,5})?$/;

// The headers of a request the pages never get: the cookies and the token
// of a player. The server renders only what a guest sees (DEC-100163), so
// no loader can read them even by mistake.
const withheld = new Set(['cookie', 'authorization']);

export function contentSecurityPolicy(nonce: string): string {
  return [
    "default-src 'self'",
    `script-src 'self' 'nonce-${nonce}'`,
    "style-src 'self'",
    "img-src 'self' data:",
    "font-src 'self'",
    "connect-src 'self'",
    "frame-ancestors 'none'",
    "base-uri 'none'",
    "form-action 'self'",
    "object-src 'none'",
  ].join('; ');
}

// routeOf names the route of a path for the metrics, from a short list so
// that a stranger path makes no new series.
export function routeOf(path: string): string {
  const page = path.endsWith('.data') ? path.slice(0, -'.data'.length) : path;
  const known = ['/live', '/bets', '/signin', '/signup', '/profile', '/deposit', '/rules', '/responsible', '/robots.txt', '/sitemap.xml'];
  const name = page === '/' || page === '/_root' ? 'line' : page.startsWith('/event/') ? 'event' : known.includes(page) ? page.slice(1) : 'other';
  return path.endsWith('.data') ? `${name}.data` : name;
}

export function siteHandler(deps: SiteDeps) {
  return (req: IncomingMessage, res: ServerResponse) => void serve(deps, req, res);
}

async function serve(deps: SiteDeps, req: IncomingMessage, res: ServerResponse): Promise<void> {
  const started = performance.now();
  const trace = newTrace();
  let route = 'other';
  res.once('finish', () => deps.metrics.observe(route, res.statusCode, (performance.now() - started) / 1000));
  res.setHeader('Referrer-Policy', 'same-origin');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  try {
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      res.setHeader('Allow', 'GET, HEAD');
      return plain(res, 405, 'Method Not Allowed');
    }
    const url = new URL(req.url ?? '/', 'http://site');
    const file = deps.files.get(url.pathname);
    if (file !== undefined) {
      route = 'static';
      return sendFile(req, res, file);
    }
    route = routeOf(url.pathname);
    if (deps.metrics.inFlight >= deps.config.maxInFlight) {
      deps.metrics.overloaded++;
      return plain(res, 503, ru.errors.unavailable);
    }
    deps.metrics.inFlight++;
    try {
      await renderPage(deps, req, res, url, trace);
    } finally {
      deps.metrics.inFlight--;
    }
  } catch (error) {
    log('error', 'a page failed', { trace_id: trace.traceId, route, error: String(error) });
    if (!res.headersSent) {
      plain(res, 500, ru.errors.unavailable);
    } else {
      res.destroy();
    }
  }
}

async function renderPage(deps: SiteDeps, req: IncomingMessage, res: ServerResponse, url: URL, trace: Trace): Promise<void> {
  const host = hostPattern.exec((req.headers.host ?? '').toLowerCase());
  if (host === null) {
    return plain(res, 404, 'Not Found');
  }
  const lookup = await deps.brands.lookup(host[1], trace);
  if (lookup.kind === 'none') {
    return plain(res, 404, 'Not Found');
  }
  if (lookup.kind === 'unavailable') {
    return plain(res, 503, ru.errors.unavailable);
  }
  const catalog = deps.catalog.current();
  if (catalog === null) {
    return plain(res, 503, ru.errors.unavailable);
  }

  const headers = new Headers();
  for (const [name, value] of Object.entries(req.headers)) {
    if (value !== undefined && !withheld.has(name)) {
      headers.set(name, Array.isArray(value) ? value.join(', ') : value);
    }
  }
  // A client that goes away stops its render.
  const stop = new AbortController();
  res.once('close', () => stop.abort());
  // The origin the browser sees, for canonical addresses: web-proxy passes
  // the host with its port in X-Forwarded-Host, taken only for the same
  // domain.
  const scheme = req.headers['x-forwarded-proto'] === 'https' ? 'https' : 'http';
  const shown = hostPattern.exec(String(req.headers['x-forwarded-host'] ?? '').toLowerCase());
  const origin = `${scheme}://${shown !== null && shown[1] === host[1] ? shown[0] : host[0]}`;
  const request = new Request(`${origin}${url.pathname}${url.search}`, { method: req.method, headers, signal: stop.signal });

  const nonce = randomBytes(16).toString('base64');
  const response = await deps.render(request, {
    brand: lookup.brand,
    catalog,
    nonce,
    origin,
    demoDeposits: deps.config.demoDeposits,
    renderTimeout: deps.config.renderTimeout,
  });
  if (response.status >= 500) {
    log('error', 'a page was rendered with an error', { trace_id: trace.traceId, status: response.status });
  }
  res.statusCode = response.status;
  for (const [name, value] of response.headers) {
    res.setHeader(name, value);
  }
  res.setHeader('Content-Security-Policy', contentSecurityPolicy(nonce));
  if (response.body === null || req.method === 'HEAD') {
    res.end();
    return;
  }
  await pipeline(Readable.fromWeb(response.body as ReadableStream<Uint8Array>), res);
}

function sendFile(req: IncomingMessage, res: ServerResponse, file: StaticFile): void {
  res.statusCode = 200;
  res.setHeader('Content-Type', file.type);
  res.setHeader('Content-Length', file.body.length);
  res.setHeader('Cache-Control', file.immutable ? 'public, max-age=31536000, immutable' : 'no-cache');
  res.end(req.method === 'HEAD' ? undefined : file.body);
}

function plain(res: ServerResponse, status: number, text: string): void {
  res.statusCode = status;
  res.setHeader('Content-Type', 'text/plain; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  res.end(text);
}
