// @vitest-environment node
import { readFileSync } from 'node:fs';
import { describe, expect, test } from 'vitest';
import { add, compare, formatAmount, formatEntry, formatOdds, fractionDigits, isDecimal, mulTrunc, readAmount, subtract } from './money.ts';

describe('mulTrunc', () => {
  test.each([
    { a: '10', b: '1.95', want: '19.5' },
    { a: '0.1', b: '0.2', want: '0.02' },
    // 18 digits of each: the product drops every digit past the 18th.
    { a: '0.333333333333333333', b: '3', want: '0.999999999999999999' },
    { a: '1.000000000000000001', b: '1.5', want: '1.500000000000000001' },
    { a: '123456789.123456789', b: '2.71', want: '334567898.52456789819' },
    { a: '-2', b: '1.5', want: '-3' },
    // Toward zero for a negative product too, as money.MulTrunc.
    { a: '-0.000000000000000001', b: '0.5', want: '0' },
  ])('$a × $b = $want', ({ a, b, want }) => {
    expect(mulTrunc(a, b)).toBe(want);
  });

  test('a value that is no decimal of BFF is refused', () => {
    expect(() => mulTrunc('1e3', '2')).toThrow(RangeError);
    expect(() => mulTrunc('0.1234567890123456789', '2')).toThrow(RangeError);
  });

  // The table pkg/money checks money.MulTrunc of Go against: the payout the
  // slip shows drops the digits the ledger drops, toward zero, never
  // rounding (MEC-WEB, MEC-LEDGER).
  const shared = JSON.parse(readFileSync(new URL('../../../pkg/money/testdata/multrunc.json', import.meta.url), 'utf8')) as {
    cases: { a: string; b: string; want: string }[];
  };
  test('the shared table has cases', () => {
    expect(shared.cases.length).toBeGreaterThan(10);
  });
  test.each(shared.cases)('as money.MulTrunc of Go: $a × $b = $want', ({ a, b, want }) => {
    expect(mulTrunc(a, b)).toBe(want);
  });
});

describe('arithmetic and comparison', () => {
  test.each([
    { a: '0.1', b: '0.2', sum: '0.3', order: -1 },
    { a: '12.50', b: '12.5', sum: '25', order: 0 },
    { a: '100', b: '99.999999999999999999', sum: '199.999999999999999999', order: 1 },
  ])('$a and $b', ({ a, b, sum, order }) => {
    expect(add(a, b)).toBe(sum);
    expect(compare(a, b)).toBe(order);
  });

  test.each([
    { a: '18', b: '10', want: '8' },
    { a: '0', b: '10', want: '-10' },
    { a: '0.3', b: '0.1', want: '0.2' },
    { a: '10', b: '10.000000000000000001', want: '-0.000000000000000001' },
  ])('$a − $b = $want', ({ a, b, want }) => {
    expect(subtract(a, b)).toBe(want);
  });

  test.each([
    { value: '10', digits: 0 },
    { value: '10.5', digits: 1 },
    { value: '0.004120', digits: 6 },
  ])('$value has $digits fractional digits', ({ value, digits }) => {
    expect(fractionDigits(value)).toBe(digits);
  });

  test.each(['1', '-1.5', '0.000000000000000001'])('%s is a decimal', (value) => {
    expect(isDecimal(value)).toBe(true);
  });

  test.each(['', '1.', '.5', '+1', '1e2', '1,5', ' 1', 'NaN', '0.0000000000000000001'])('%j is not a decimal', (value) => {
    expect(isDecimal(value)).toBe(false);
  });
});

describe('readAmount', () => {
  test.each([
    { typed: '10', want: '10' },
    { typed: '10,5', want: '10.5' },
    { typed: ' 1 000.25 ', want: '1000.25' },
    { typed: '', want: null },
    { typed: 'abc', want: null },
    { typed: '-5', want: null },
    { typed: '1.2.3', want: null },
  ])('$typed reads as $want', ({ typed, want }) => {
    expect(readAmount(typed)).toBe(want);
  });
});

describe('formatAmount', () => {
  // Intl writes a narrow no-break space in some locales; the tests compare
  // the digits and the signs, not the kind of space.
  const plain = (text: string) => text.replace(/\s/g, ' ');

  test.each([
    { amount: '120', currency: 'EUR', digits: 2, locale: 'ru-RU', want: '120,00 €' },
    { amount: '15400', currency: 'JPY', digits: 0, locale: 'ru-RU', want: '15 400 ¥' },
    { amount: '19.999', currency: 'EUR', digits: 2, locale: 'en-IE', want: '€19.99' },
    // Digits past those of the currency are dropped, not rounded up.
    { amount: '0.0041209', currency: 'BTC', digits: 6, locale: 'ru-RU', want: '0,004120 BTC' },
    // A long amount keeps every digit: the string is never a float.
    { amount: '12345678901234567.89', currency: 'USD', digits: 2, locale: 'en-IE', want: 'US$12,345,678,901,234,567.89' },
    // A code Intl does not know goes after the number.
    { amount: '5', currency: 'USDT', digits: 2, locale: 'de-DE', want: '5,00 USDT' },
  ])('$amount $currency in $locale is $want', ({ amount, currency, digits, locale, want }) => {
    expect(plain(formatAmount(amount, currency, digits, locale))).toBe(want);
  });
});

describe('formatEntry', () => {
  const plain = (text: string) => text.replace(/\s/g, ' ');

  test.each([
    { amount: '18', digits: 2, locale: 'ru-RU', want: '+18,00' },
    { amount: '-10', digits: 2, locale: 'ru-RU', want: '-10,00' },
    { amount: '0', digits: 2, locale: 'en-IE', want: '0.00' },
    // Dropped toward zero, as the ledger drops them.
    { amount: '-0.019', digits: 2, locale: 'en-IE', want: '-0.01' },
    { amount: '1500', digits: 0, locale: 'de-DE', want: '+1.500' },
    // Beyond the 15 or so digits a float holds.
    { amount: '-12345678901234567.89', digits: 2, locale: 'en-IE', want: '-12,345,678,901,234,567.89' },
  ])('$amount in $locale is $want', ({ amount, digits, locale, want }) => {
    expect(plain(formatEntry(amount, digits, locale)).replace('−', '-')).toBe(want);
  });
});

describe('formatOdds', () => {
  test.each([
    { odds: '1.95', want: '1.95' },
    { odds: '11', want: '11.00' },
    { odds: '2.5', want: '2.50' },
    { odds: '1.955', want: '1.955' },
  ])('$odds shows as $want', ({ odds, want }) => {
    expect(formatOdds(odds)).toBe(want);
  });
});
