import { randomUUID } from 'node:crypto';
import { expect, test } from '@playwright/test';
import { brandA, brandAID, clientInProxyLog, proxyLog, rateLimitKeys } from './stand.js';

// AC-100004 and AC-100005 through web-proxy: a guest reads the catalog and
// takes a ticket without a sign-in; BFF counts the limit of an address by
// the client the proxy saw, and an X-Forwarded-For a client forges never
// reaches it, since the proxy replaces it; and the log of the proxy holds
// no ticket, query string, cookie or Authorization.

test('a guest reads the catalog and takes a ticket without a sign-in', async ({ request }) => {
  const catalog = await request.get(`${brandA}/api/catalog/events`);
  expect(catalog.status(), await catalog.text()).toBe(200);
  const ticket = await request.post(`${brandA}/api/realtime/guest-ticket`, { data: { brand_id: brandAID } });
  expect(ticket.status(), await ticket.text()).toBe(200);
  expect((await ticket.json()).ticket).toMatch(/^v1\./);
});

// The key of the counter is the address the proxy logs for the client: with
// BFF_TRUSTED_PROXIES that is not the address the proxy comes from, BFF
// counts the proxy itself, or the gateway of its network, and the key is
// another. A counter lives two seconds and a lookup through docker compose
// may take as long on a loaded runner, so the request and the lookup are
// repeated until the key is there.
test('the limit of BFF counts the client the proxy saw, never an X-Forwarded-For of the client', async ({ request }) => {
  const forged = '203.0.113.77';
  const path = `/api/catalog/events/${randomUUID()}`;
  let keys: string[] = [];
  let client = '';
  await expect
    .poll(
      async () => {
        const answer = await request.get(`${brandA}${path}`, { headers: { 'X-Forwarded-For': forged } });
        expect(answer.status(), await answer.text()).toBe(404);
        keys = rateLimitKeys();
        client = clientInProxyLog(proxyLog(), path);
        return client !== '' && keys.some((key) => key.startsWith(`ratelimit:ip:${client}:`));
      },
      { message: 'a counter of the address the proxy logs for the client', timeout: 30_000 },
    )
    .toBe(true);
  expect(client).not.toBe(forged);
  expect(keys.filter((key) => key.includes(forged))).toEqual([]);
});

test('the log of the proxy holds no ticket, query string, cookie or Authorization', async ({ request }) => {
  const issued = await request.post(`${brandA}/api/realtime/guest-ticket`, { data: { brand_id: brandAID } });
  const ticket = (await issued.json()).ticket as string;
  const marker = randomUUID();
  await request.get(`${brandA}/ws?ticket=${ticket}`);
  await request.get(`${brandA}/api/catalog/events?marker=query-${marker}`, {
    headers: { Authorization: `Bearer authorization-${marker}`, Cookie: `__Host-pb_access=cookie-${marker}` },
  });

  // The lines reach the log of the container within a moment.
  let log = '';
  await expect
    .poll(() => {
      log = proxyLog();
      return log.includes('/ws ') && log.includes('/api/catalog/events ');
    })
    .toBe(true);
  for (const secret of [ticket, ticket.split('.')[2], marker, 'ticket=', 'Bearer', '__Host-pb_access']) {
    expect(log.includes(secret), `the log of the proxy holds ${secret.slice(0, 40)}`).toBe(false);
  }
});
