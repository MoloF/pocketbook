import { expect, test } from '@playwright/test';
import { erase, signInOnSite, signUp } from './stand.js';

// The profile of a player (MEC-WEB-UI, «Профиль, сайт»): the daily limit,
// the KYC stub and erasing the account, each from its form.
test('a player sets a limit, sends a document and erases the account from the profile', async ({ page, request }) => {
  const player = await signUp(request);
  let erased = false;
  try {
    await signInOnSite(page, player);
    await page.getByRole('link', { name: 'Профиль' }).click();

    await page.getByLabel('Лимит на день, USD').fill('50');
    const limit = page.waitForResponse((r) => r.url().endsWith('/api/me/limits'));
    await page.getByRole('button', { name: 'Сохранить лимит' }).click();
    expect((await limit).status()).toBe(200);
    await expect(page.getByRole('status').filter({ hasText: 'Лимит сохранён.' })).toBeVisible();

    await page.getByLabel('Номер документа').fill('E2E-0001');
    const kyc = page.waitForResponse((r) => r.url().endsWith('/api/me/kyc'));
    await page.getByRole('button', { name: 'Отправить документ' }).click();
    expect((await kyc).status()).toBe(200);
    await expect(page.getByLabel('Номер документа')).toHaveValue('');

    page.once('dialog', (dialog) => void dialog.accept());
    const erasure = page.waitForResponse((r) => r.url().endsWith('/api/me') && r.request().method() === 'DELETE');
    await page.getByRole('button', { name: 'Удалить счёт' }).click();
    expect((await erasure).status()).toBe(204);
    erased = true;
    await expect(page.getByRole('banner').getByRole('link', { name: 'Войти' })).toBeVisible();
  } finally {
    if (!erased) {
      await erase(request, player);
    }
  }
});
