// The brand form's request and how its answer reads (PUT /admin/brand).

import { themes, type Brand } from '@pocketbook/ui/brand';
import { ru } from './i18n/ru.ts';

// bodyOf is the body of PUT /admin/brand: the settings and the version they
// were read at, 0 for a brand without settings of its own.
export function bodyOf(brand: Brand) {
  return {
    name: brand.name ?? '',
    domain: brand.domain ?? '',
    region: brand.region ?? '',
    locale: brand.locale ?? '',
    theme: brand.theme ?? themes[0],
    operator: brand.operator ?? '',
    license: brand.license ?? '',
    accept_higher_odds: brand.accept_higher_odds === true,
    currencies: (brand.currencies ?? []).map((c) => ({
      currency: c.currency,
      decimals: c.decimals ?? 0,
      stake_min: c.stake_min ?? '',
      stake_max: c.stake_max ?? '',
      enabled: c.enabled === true,
      is_default: c.is_default === true,
    })),
    // JSON writes an int64 of the contracts as a string; BFF reads the
    // version back as a number, which holds a counter exactly.
    version: parseInt(brand.version ?? '0', 10),
  };
}

// saveOutcome tells the admin how a save ended, and whether the form shows
// the settings as they are now: after a stale version, so the change is
// typed again on them, and when no answer came, as they may have been
// saved. A refused save keeps what the admin typed.
export function saveOutcome(status: number, code: string | undefined): { text: string; reread: boolean } {
  const known = status === 400 || status === 413 ? 'BAD_REQUEST' : status === 403 ? 'FORBIDDEN' : status === 429 ? 'RATE_LIMITED' : status === 409 ? code : undefined;
  const text = ru.brand.refused[known ?? ''];
  if (text !== undefined) {
    return { text, reread: known === 'STALE_VERSION' };
  }
  return { text: ru.brand.unknown, reread: true };
}
