// Money and odds in the browser (MEC-WEB-UI, «Правила интерфейса»). Amounts
// and odds come from BFF as decimal strings and stay strings: a binary
// float would lose digits, so this module never makes one. Arithmetic is
// done on bigint, in units of 10^-18 — the 18 fractional digits of the
// columns of money (MEC-LEDGER) — and formatting hands the string itself to
// Intl.NumberFormat, which reads a string as an exact decimal.

// FRACTION is the number of digits after the point an amount may have, as
// numeric(36,18) of the ledger holds it.
const FRACTION = 18;
const UNIT = 10n ** BigInt(FRACTION);

// A decimal as BFF writes it: an optional minus, digits, and digits after a
// point. No exponent, no plus, no spaces.
const DECIMAL = /^-?\d+(\.\d+)?$/;

export function isDecimal(value: string): boolean {
  const match = DECIMAL.exec(value);
  return match !== null && (match[1] ?? '.').length - 1 <= FRACTION;
}

// units turns a decimal string into its number of 10^-18. It throws on a
// string that is not a decimal of at most 18 fractional digits: such a
// value cannot have come from BFF.
function units(value: string): bigint {
  if (!isDecimal(value)) {
    throw new RangeError(`not a decimal of at most ${FRACTION} fractional digits: ${JSON.stringify(value)}`);
  }
  const negative = value.startsWith('-');
  const [whole, fraction = ''] = (negative ? value.slice(1) : value).split('.');
  const magnitude = BigInt(whole) * UNIT + BigInt(fraction.padEnd(FRACTION, '0'));
  return negative ? -magnitude : magnitude;
}

// decimal writes a number of 10^-18 back as a string, without the zeros at
// the end of its fraction: 12.5, not 12.500000000000000000.
function decimal(value: bigint): string {
  const negative = value < 0n;
  const magnitude = negative ? -value : value;
  const whole = magnitude / UNIT;
  const fraction = (magnitude % UNIT).toString().padStart(FRACTION, '0').replace(/0+$/, '');
  return `${negative ? '-' : ''}${whole}${fraction === '' ? '' : `.${fraction}`}`;
}

// mulTrunc returns a × b with every digit after the 18th past the point
// dropped toward zero, as money.MulTrunc of the ledger does: the possible
// payout of a bet is stake × odds, and nothing is rounded up.
export function mulTrunc(a: string, b: string): string {
  return decimal((units(a) * units(b)) / UNIT);
}

export function add(a: string, b: string): string {
  return decimal(units(a) + units(b));
}

export function subtract(a: string, b: string): string {
  return decimal(units(a) - units(b));
}

// compare returns -1, 0 or 1 as a is less than, equal to or greater than b.
export function compare(a: string, b: string): number {
  const difference = units(a) - units(b);
  return difference < 0n ? -1 : difference > 0n ? 1 : 0;
}

// fractionDigits is the number of digits after the point of a decimal.
export function fractionDigits(value: string): number {
  const point = value.indexOf('.');
  return point < 0 ? 0 : value.length - point - 1;
}

// readAmount reads what a player typed into a field of an amount: a comma
// or a point between the whole and the fraction, spaces ignored. It gives
// the decimal string, or null when the text is no amount.
export function readAmount(typed: string): string | null {
  const value = typed.replace(/\s/g, '').replace(',', '.');
  return isDecimal(value) && !value.startsWith('-') ? value : null;
}

// formatAmount writes an amount in the currency of an account for the
// locale of the brand, with the number of digits of the currency in the
// settings of the brand (JPY 0, BTC 6). Digits past them are dropped, never
// rounded up. A code Intl does not know is written after the number.
export function formatAmount(amount: string, currency: string, digits: number, locale: string): string {
  const exact = amount as Intl.StringNumericLiteral;
  const options: Intl.NumberFormatOptions = {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
    roundingMode: 'trunc',
  };
  try {
    return new Intl.NumberFormat(locale, { ...options, style: 'currency', currency }).format(exact);
  } catch {
    return `${new Intl.NumberFormat(locale, options).format(exact)} ${currency}`;
  }
}

// formatEntry writes a ledger entry without its currency, which the column
// names: a credit with a plus, a debit with a minus, zero bare.
export function formatEntry(amount: string, digits: number, locale: string): string {
  return new Intl.NumberFormat(locale, {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
    roundingMode: 'trunc',
    signDisplay: 'exceptZero',
  }).format(amount as Intl.StringNumericLiteral);
}

// formatOdds writes odds with a point and at least two digits after it:
// 1.95, 11.00. It never drops a digit: the button shows the odds the bet is
// placed at.
export function formatOdds(odds: string): string {
  if (!isDecimal(odds)) {
    return odds;
  }
  const [whole, fraction = ''] = odds.split('.');
  return `${whole}.${fraction.padEnd(2, '0')}`;
}
