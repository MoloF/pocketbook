// How the back-office writes ids, times and money. A player is shown by a
// mask only (MEC-PII): the full id is in the links and requests, never on
// the screen.

import { digitsOf, localeOf, type Brand } from '@pocketbook/ui/brand';
import { isLive, isPrematch, type CatalogEvent } from '@pocketbook/ui/catalog';
import { formatAmount, formatEntry } from '@pocketbook/ui/money';
import { ru } from './i18n/ru.ts';

export const maskPlayer = (playerId: string) => `pl_${playerId.slice(-6)}`;

export const shortBet = (betId: string) => `bet_${betId.slice(-6)}`;

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export const isUuid = (value: string) => uuid.test(value);

const clock = new Intl.DateTimeFormat('ru-RU', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });

// formatTime writes a moment as design-system tables do, «ДД.ММ ЧЧ:ММ:СС»,
// in the browser's zone.
export function formatTime(at: string | undefined): string {
  if (at === undefined) {
    return '';
  }
  const part = Object.fromEntries(clock.formatToParts(new Date(at)).map(({ type, value }) => [type, value]));
  return `${part.day}.${part.month} ${part.hour}:${part.minute}:${part.second}`;
}

// moneyOf formats amounts in the brand's locale with each currency's
// digits.
export function moneyOf(brand: Brand) {
  return {
    amount: (amount: string, currency: string) => formatAmount(amount, currency, digitsOf(brand, currency), localeOf(brand)),
    entry: (amount: string, currency: string) => formatEntry(amount, digitsOf(brand, currency), localeOf(brand)),
  };
}

// stateOf tells whether a match is upcoming, live with its minute and
// score, or over.
export function stateOf(event: CatalogEvent): string {
  if (isLive(event)) {
    return ru.line.live(event.minute ?? 0, event.home_score ?? 0, event.away_score ?? 0);
  }
  return isPrematch(event) ? ru.line.prematch : ru.line.finished;
}
