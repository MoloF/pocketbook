import { expect, test, type Page } from '@playwright/test';
import { backOffice, brandAID, fetchFromPage } from './stand.js';

// MEC-WEB: the staff signs in to the back-office with a code of the client
// pocketbook-bff-staff and PKCE S256. The realm asks for the password on its
// own page; BFF trades the code and sets the cookies on the host of the
// back-office.

const password = process.env.KEYCLOAK_TEST_USER_PASSWORD ?? '';

// signInAtTheRealm goes through the pages of the realm: the user name, then
// the password.
async function signInAtTheRealm(page: Page, username: string): Promise<void> {
  await page.locator('#username').fill(username);
  await page.locator('#kc-login').click();
  await page.locator('#password').fill(password);
  await page.locator('#kc-login').click();
}

test('a member of the staff signs in with a code and PKCE', async ({ page, context }) => {
  expect(password, 'make e2e hands KEYCLOAK_TEST_USER_PASSWORD over').not.toBe('');
  await page.goto(`${backOffice}/api/staff/login`);
  const authorize = new URL(page.url());
  expect(authorize.searchParams.get('client_id')).toBe('pocketbook-bff-staff');
  expect(authorize.searchParams.get('code_challenge_method')).toBe('S256');
  expect(authorize.searchParams.get('code_challenge')).toBeTruthy();

  await signInAtTheRealm(page, 'support-a');
  await page.waitForURL(`${backOffice}/`);

  expect(await page.evaluate(() => document.cookie)).toBe('');
  const cookies = await context.cookies(backOffice);
  expect(cookies.find((c) => c.name === '__Host-pb_access')).toMatchObject({ httpOnly: true, secure: true, sameSite: 'Strict' });
  expect(cookies.find((c) => c.name === '__Host-pb_pkce')).toBeUndefined();

  const session = await fetchFromPage(page, '/api/session');
  expect(session.status, session.body).toBe(200);
  expect(JSON.parse(session.body)).toMatchObject({ brand_id: brandAID, roles: ['support'] });
});

test('the realm gives a player no code of the staff', async ({ page, context }) => {
  await page.goto(`${backOffice}/api/staff/login`);
  await page.locator('#username').fill('019b2400-0000-7000-8000-00000000000a');
  await page.locator('#kc-login').click();
  // The player is turned away before its password is asked for, and the
  // browser never comes back to the callback.
  await expect(page.getByText('Access denied')).toBeVisible();
  await expect(page.locator('#password')).toHaveCount(0);
  expect(new URL(page.url()).host).not.toBe(new URL(backOffice).host);
  expect((await context.cookies(backOffice)).find((c) => c.name === '__Host-pb_access')).toBeUndefined();
});
