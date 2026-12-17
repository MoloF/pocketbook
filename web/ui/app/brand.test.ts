// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { currenciesOf, digitsOf, localeOf, themeOf, type Brand } from './brand.ts';

const brand: Brand = {
  brand_id: 'b',
  currencies: [
    { currency: 'EUR', decimals: 2, enabled: true, is_default: true },
    { currency: 'JPY', decimals: 0 },
    { currency: 'BTC', decimals: 8, enabled: true },
  ],
};

describe("a brand's settings", () => {
  test('a player is offered the enabled currencies only', () => {
    expect(currenciesOf(brand).map((c) => c.currency)).toEqual(['EUR', 'BTC']);
    expect(currenciesOf({ brand_id: 'b' })).toEqual([]);
  });

  // A bet keeps its currency after the brand turns it off, and its amounts
  // keep their digits.
  test.each([
    { currency: 'BTC', want: 8 },
    { currency: 'JPY', want: 0 },
    { currency: 'USD', want: 2 },
  ])('$currency has $want digits', ({ currency, want }) => {
    expect(digitsOf(brand, currency)).toBe(want);
  });

  test.each([
    { theme: 'solar', want: 'solar' },
    { theme: 'neon', want: 'nord' },
    { theme: undefined, want: 'nord' },
  ])('the theme $theme is the palette $want', ({ theme, want }) => {
    expect(themeOf({ brand_id: 'b', theme })).toBe(want);
  });

  test('a brand without a locale formats as ru-RU', () => {
    expect(localeOf({ brand_id: 'b' })).toBe('ru-RU');
    expect(localeOf({ brand_id: 'b', locale: 'en-IE' })).toBe('en-IE');
  });
});
