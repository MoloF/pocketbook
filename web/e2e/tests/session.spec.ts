import { randomUUID } from 'node:crypto';
import { expect, test } from '@playwright/test';
import { bearerOf, brandA, erase, fetchFromPage, openPage, pageHeader, signInFromPage, signUp, type Player } from './stand.js';

// AC-100003: the session of the browser lives in cookies BFF sets, which no
// script of the page can read; a request by the cookie that does not come
// from a page of the site is refused before any service; the end of the
// session ends it in the realm too.

const bet = {
  selections: [{ selection_id: '6f0c2a7e-3c1d-4b8a-9f5e-1d2c3b4a5f60', odds: '1.85', odds_version: 1 }],
  stake: '10',
  currency: 'USD',
};

let player: Player;

test.beforeEach(async ({ request }) => {
  player = await signUp(request);
});

test.afterEach(async ({ request }) => {
  await erase(request, player);
});

test('the cookies of the session are out of reach of the script', async ({ page, context }) => {
  await openPage(page);
  const signedIn = await signInFromPage(page, player);
  expect(signedIn.status, signedIn.body).toBe(200);
  expect(Object.keys(JSON.parse(signedIn.body)).sort()).toEqual(['expires_in', 'refresh_expires_in']);
  expect(signedIn.body).not.toMatch(/token|eyJ/);

  expect(await page.evaluate(() => document.cookie)).toBe('');
  const cookies = await context.cookies(brandA);
  const access = cookies.find((c) => c.name === '__Host-pb_access');
  const refresh = (await context.cookies(`${brandA}/api/session`)).find((c) => c.name === '__Secure-pb_refresh');
  expect(access).toMatchObject({ httpOnly: true, secure: true, sameSite: 'Strict', path: '/' });
  expect(refresh).toMatchObject({ httpOnly: true, secure: true, sameSite: 'Strict', path: '/api/session' });
  expect(cookies.find((c) => c.name === '__Secure-pb_refresh')).toBeUndefined();

  const session = await fetchFromPage(page, '/api/session');
  expect(session.status, session.body).toBe(200);
  expect(JSON.parse(session.body)).toMatchObject({ roles: ['player'] });
});

test('a refresh gives new cookies', async ({ page, context }) => {
  await openPage(page);
  expect((await signInFromPage(page, player)).status).toBe(200);
  const before = await context.cookies(`${brandA}/api/session`);

  const renewed = await fetchFromPage(page, '/api/session/refresh', { method: 'POST', headers: pageHeader });
  expect(renewed.status, renewed.body).toBe(200);
  expect(renewed.body).not.toMatch(/token|eyJ/);
  const after = await context.cookies(`${brandA}/api/session`);
  for (const name of ['__Host-pb_access', '__Secure-pb_refresh']) {
    const old = before.find((c) => c.name === name)?.value;
    const fresh = after.find((c) => c.name === name)?.value;
    expect(fresh, name).toBeTruthy();
    expect(fresh, name).not.toBe(old);
  }
  expect((await fetchFromPage(page, '/api/session')).status).toBe(200);
});

test('after DELETE /session the realm refuses the old refresh token', async ({ page, context, request }) => {
  await openPage(page);
  expect((await signInFromPage(page, player)).status).toBe(200);
  const refresh = (await context.cookies(`${brandA}/api/session`)).find((c) => c.name === '__Secure-pb_refresh')?.value;
  expect(refresh).toBeTruthy();

  const closed = await fetchFromPage(page, '/api/session', { method: 'DELETE', headers: pageHeader });
  expect(closed.status, closed.body).toBe(204);
  expect((await context.cookies(`${brandA}/api/session`)).map((c) => c.name)).toEqual([]);
  expect((await fetchFromPage(page, '/api/session')).status).toBe(401);

  const reused = await request.post(`${brandA}/api/token/refresh`, { data: { refresh_token: refresh } });
  expect(reused.status(), await reused.text()).toBe(401);
});

test('a request by the cookie that no page of the site sends is refused and places no bet', async ({ page, context, request }) => {
  await openPage(page);
  expect((await signInFromPage(page, player)).status).toBe(200);

  const withoutHeader = await fetchFromPage(page, '/api/bets', { method: 'POST', headers: { 'Idempotency-Key': randomUUID() }, body: bet });
  expect(withoutHeader.status, withoutHeader.body).toBe(403);
  expect(JSON.parse(withoutHeader.body).code).toBe('CSRF');

  // The cookies of the browser with the Origin of another site.
  const foreign = await context.request.post(`${brandA}/api/bets`, {
    headers: { Origin: 'http://evil.localhost:8000', 'Idempotency-Key': randomUUID(), ...pageHeader },
    data: bet,
  });
  expect(foreign.status(), await foreign.text()).toBe(403);
  expect((await foreign.json()).code).toBe('CSRF');

  const bets = await fetchFromPage(page, '/api/bets');
  expect(bets.status, bets.body).toBe(200);
  expect(JSON.parse(bets.body).bets ?? []).toEqual([]);

  // The same bet with the header Authorization needs no check, as k6 sends
  // it: it reaches wallet-service, whatever the rules answer.
  const token = await bearerOf(request, player);
  const bearer = await request.post(`${brandA}/api/bets`, {
    headers: { Origin: 'http://evil.localhost:8000', Authorization: `Bearer ${token}`, 'Idempotency-Key': randomUUID() },
    data: bet,
  });
  expect(bearer.status(), await bearer.text()).not.toBe(403);
});
