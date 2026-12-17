import { readFileSync } from 'node:fs';
import { expect, test } from '@playwright/test';
import { compose } from './stand.js';

// AC-100011: every function of the core is reached from the interface. The
// web-proxy log must show a call of every BFF route but the two sign-in
// routes k6 and the tests use. A Go test keeps routes.txt equal to BFF's
// route table.

const routesFile = new URL('../../../internal/bff/testdata/routes.txt', import.meta.url);
const noScreen = ['POST /signin', 'POST /token/refresh'];

// calledIn finds a call of the route in the access log, whose lines hold
// "METHOD host/api/path HTTP/…" (web-proxy/nginx.conf); a {parameter}
// matches one path segment.
function calledIn(log: string, route: string): boolean {
  const [method, path] = route.split(' ');
  const pattern = path.replace(/[.*+?^$()|[\]\\]/g, '\\$&').replace(/\{[a-z]+\}/g, '[^/ ]+');
  return new RegExp(`"${method} [a-z.-]+/api${pattern} HTTP/`).test(log);
}

test('every route of BFF is called through the proxy', () => {
  const since = process.env.E2E_STARTED_AT;
  expect(since, 'the global setup sets the start of the run').toBeTruthy();
  const log = compose('logs', '--no-color', '--no-log-prefix', '--since', since ?? '', 'web-proxy');
  const routes = readFileSync(routesFile, 'utf8').split('\n').filter((route) => route !== '' && !noScreen.includes(route));
  expect(routes.length).toBeGreaterThan(20);
  expect(routes.filter((route) => !calledIn(log, route))).toEqual([]);
});
