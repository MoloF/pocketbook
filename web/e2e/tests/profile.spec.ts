import { expect, test } from '@playwright/test';
import { erase, signInOnSite, signUp } from './stand.js';

// The profile of a player (MEC-WEB-UI, «Профиль, сайт»): the daily limit,
// the KYC stub and erasing the account, each from its form.
test('a player sets a limit, sends a document and erases the account from the profile', async ({ page, request }) => {
  const player = await signUp(request);
  let erased = false;
  try {
    await signInOnSite(page, player);

    // The read of the profile is held back: until it comes, the page says
    // it is loading and has no field of the limit for the answer to wipe.
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => (release = resolve));
    await page.route('**/api/me', async (route) => {
      if (route.request().method() === 'GET') {
        await held;
      }
      await route.fallback();
    });
    await page.getByRole('link', { name: 'Профиль' }).click();
    const limitField = page.getByLabel('Лимит на день, USD');
    await expect(page.getByText('Загружаем профиль…')).toBeVisible();
    await expect(limitField).toHaveCount(0);
    release();
    await expect(limitField).toBeVisible();
    await page.unroute('**/api/me');

    const saveLimit = page.getByRole('button', { name: 'Сохранить лимит' });
    await limitField.fill('');
    await saveLimit.click();
    await expect(page.getByRole('alert').filter({ hasText: 'Введите сумму лимита' })).toBeVisible();

    await limitField.fill('50');
    const limit = page.waitForResponse((r) => r.url().endsWith('/api/me/limits'));
    await saveLimit.click();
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
