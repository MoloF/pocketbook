// The server of the site of the brands (MEC-WEB, DEC-100161): its own
// server on node:http, with the pages on SITE_HTTP_ADDR and /healthz and
// /metrics on SITE_ADMIN_ADDR. Started by
//
//   NODE_ENV=production node --max-old-space-size=256 server/main.ts
//
// after `pnpm --dir web/site run build`; Node runs the TypeScript of this
// directory as it is, and the pages come from the build (server/app.ts).
// The build leaves React to node_modules, whose packages pick their
// production or development build by NODE_ENV when they are imported: the
// variable, not the build, decides which one renders the pages.
// SIGTERM stops taking requests, lets the ones begun finish within
// SITE_SHUTDOWN_TIMEOUT and exits.

import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import { BrandCache } from './brands.ts';
import { CatalogCache } from './catalog.ts';
import { hostPort, readConfig } from './config.ts';
import { log } from './log.ts';
import { Metrics } from './metrics.ts';
import { siteHandler, type Render } from './site.ts';
import { readStaticFiles } from './static.ts';
import { startWatchdog } from './watchdog.ts';

const config = readConfig(process.env);
const build = new URL('../build/', import.meta.url);
const { render } = (await import(new URL('server/index.js', build).href)) as { render: Render };
const files = readStaticFiles(new URL('client/', build).pathname);

const watchdog = startWatchdog(config.watchdogStall, config.watchdogReportEvery);
const catalog = new CatalogCache(config.bffURL, config.bffTimeout, config.catalogTTL, config.catalogMaxStale);
const brands = new BrandCache(config.bffURL, config.bffTimeout, config.brandTTL);
const metrics = new Metrics(() => catalog.ageSeconds(), () => watchdog.stalls());

const pages = createServer(
  {
    // A request has this long to send its headers, and to send itself.
    headersTimeout: 5_000,
    requestTimeout: 10_000,
    // Longer than the 60 s nginx keeps an idle connection to the site, so
    // the proxy, not the site, closes it and never sends into a closing one.
    keepAliveTimeout: 75_000,
  },
  siteHandler({ config, metrics, brands, catalog, files, render }),
);

// /healthz answers 200 once there is a catalog to render from: before the
// first read, and after SITE_CATALOG_MAX_STALE without one, pages are 503.
const admin = createServer((req, res) => {
  if (req.url === '/healthz') {
    const ready = catalog.current() !== null;
    res.writeHead(ready ? 200 : 503, { 'Content-Type': 'text/plain' }).end(ready ? 'ok' : 'no catalog');
  } else if (req.url === '/metrics') {
    res.writeHead(200, { 'Content-Type': 'text/plain; version=0.0.4' }).end(metrics.text());
  } else {
    res.writeHead(404).end();
  }
});

async function listen(server: Server, addr: string): Promise<void> {
  const { host, port } = hostPort(addr);
  server.listen(port, host);
  await once(server, 'listening');
}

catalog.start();
await listen(pages, config.httpAddr);
await listen(admin, config.adminAddr);
log('info', 'the site serves', { addr: config.httpAddr, admin_addr: config.adminAddr });

async function stop(signal: string): Promise<void> {
  log('info', 'the site stops', { signal });
  const closed = once(pages, 'close');
  pages.close();
  pages.closeIdleConnections();
  // The requests begun get SITE_SHUTDOWN_TIMEOUT; after it their
  // connections are cut.
  const deadline = setTimeout(() => pages.closeAllConnections(), config.shutdownTimeout);
  await closed;
  clearTimeout(deadline);
  admin.close();
  admin.closeAllConnections();
  catalog.stop();
  watchdog.stop();
  log('info', 'the site has stopped');
  process.exit(0);
}

process.once('SIGTERM', () => void stop('SIGTERM'));
process.once('SIGINT', () => void stop('SIGINT'));
