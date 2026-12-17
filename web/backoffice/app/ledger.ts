// The bet card's arithmetic: a bet's entries on its player's accounts
// (GET /entries?bet_id=), their sum, what the bet gave the player in all,
// and its latches in order.

import type { Bet } from '@pocketbook/ui/bets';
import type { Latch } from '@pocketbook/ui/components';
import { add, formatOdds, subtract } from '@pocketbook/ui/money';
import { formatTime } from './format.ts';
import { ru } from './i18n/ru.ts';

export type Operation = {
  operation_id: string;
  kind?: string;
  bet_id?: string;
  created_at?: string;
  result_version?: string;
  manual?: boolean;
  currency?: string;
  entries?: { account?: string; amount?: string }[];
};

export type EntryRow = { key: string; operation: Operation; account: string; amount: string };

// oldestFirst orders operations as they happened; BFF lists the newest
// first.
export function oldestFirst(operations: Operation[]): Operation[] {
  return operations.toSorted((a, b) => (a.created_at ?? '').localeCompare(b.created_at ?? ''));
}

export function entryRows(operations: Operation[]): EntryRow[] {
  return operations.flatMap((operation) =>
    (operation.entries ?? []).map((entry, i) => ({
      key: `${operation.operation_id}-${i}`,
      operation,
      account: entry.account ?? '',
      amount: entry.amount ?? '0',
    })),
  );
}

export function entriesTotal(operations: Operation[]): string {
  return entryRows(operations).reduce((sum, row) => add(sum, row.amount), '0');
}

// betTotal is what the bet gave the player in all: the payout less the stake
// once it is settled, by the feed or by hand; nothing while it waits for its
// result or after a void, which returns the stake.
export function betTotal(bet: Bet): string {
  return bet.status === 'BET_STATUS_SETTLED' ? subtract(bet.payout ?? '0', bet.stake) : '0';
}

export function operationName(operation: Operation): string {
  const name = ru.operations[operation.kind ?? ''] ?? operation.kind ?? '';
  if (operation.manual === true) {
    return `${name}, ${ru.operationNote.manual}`;
  }
  return operation.result_version === undefined ? name : `${name}, ${ru.operationNote.version(operation.result_version)}`;
}

const feedResults = new Set(['win', 'loss', 'resettlement']);

// firstSettlement names a settlement no feed result in the entries stands
// for. A settlement by hand before any result leaves result_version 0.
function firstSettlement(bet: Bet, money: (amount: string) => string): string {
  if (bet.settled_at === undefined) {
    return ru.latches.noResult;
  }
  const version = bet.result_version ?? '0';
  return bet.manual_settlement_at !== undefined && version === '0' ? ru.latches.byHandSettled : ru.latches.result(version, money(bet.payout ?? '0'));
}

// latchesOf lists the latches in the design system's order: accepted_at;
// settled_at once per feed result version, with the payout it led to;
// voided_at; manual_settlement_at. A latch never set is listed too.
export function latchesOf(bet: Bet, operations: Operation[], money: (amount: string) => string): Latch[] {
  const at = (moment: string | undefined) => (moment === undefined ? undefined : formatTime(moment));
  const selection = bet.selections?.[0];
  const lineVersion = selection?.odds_version === undefined || selection.odds_version === '0' ? undefined : selection.odds_version;
  const latches: Latch[] = [{ name: 'accepted_at', at: at(bet.accepted_at), note: ru.latches.accepted(formatOdds(selection?.odds ?? ''), lineVersion) }];

  // The payout after an operation is the stake plus the sum of the
  // entries so far: the hold moves money between the player's own accounts.
  let sum = '0';
  const results: Latch[] = [];
  for (const operation of oldestFirst(operations)) {
    sum = add(sum, entriesTotal([operation]));
    if (feedResults.has(operation.kind ?? '') && operation.manual !== true && operation.result_version !== undefined) {
      const version = operation.result_version;
      results.push({
        name: results.length === 0 ? 'settled_at' : `settled_at · v${version}`,
        at: at(operation.created_at),
        note: ru.latches.result(version, money(add(bet.stake, sum))),
      });
    }
  }
  if (results.length === 0) {
    results.push({ name: 'settled_at', at: at(bet.settled_at), note: firstSettlement(bet, money) });
  }
  latches.push(...results);

  latches.push({ name: 'voided_at', at: at(bet.voided_at), note: bet.voided_at === undefined ? ru.latches.notVoided : ru.latches.voided });
  latches.push({
    name: 'manual_settlement_at',
    at: at(bet.manual_settlement_at),
    note:
      bet.manual_settlement_at === undefined
        ? ru.latches.notManual
        : ru.latches.manual(ru.outcomes[bet.outcome ?? ''] ?? '', money(bet.payout ?? '0')),
  });
  return latches;
}
