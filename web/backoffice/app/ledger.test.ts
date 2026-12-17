// @vitest-environment node
import type { Bet } from '@pocketbook/ui/bets';
import { describe, expect, test } from 'vitest';
import { formatTime } from './format.ts';
import { betTotal, entriesTotal, entryRows, latchesOf, operationName, type Operation } from './ledger.ts';

const at = (minute: number) => `2026-12-16T14:${String(minute).padStart(2, '0')}:00Z`;

const hold: Operation = {
  operation_id: 'o1',
  kind: 'hold',
  created_at: at(0),
  entries: [
    { account: 'cash', amount: '-10' },
    { account: 'hold', amount: '10' },
  ],
};
const winV1: Operation = {
  operation_id: 'o2',
  kind: 'win',
  created_at: at(5),
  result_version: '1',
  entries: [
    { account: 'hold', amount: '-10' },
    { account: 'cash', amount: '18' },
  ],
};
const loseV2: Operation = { operation_id: 'o3', kind: 'resettlement', created_at: at(9), result_version: '2', entries: [{ account: 'cash', amount: '-18' }] };
const byHandWin: Operation = {
  operation_id: 'o4',
  kind: 'win',
  created_at: at(7),
  manual: true,
  entries: [
    { account: 'hold', amount: '-10' },
    { account: 'cash', amount: '25' },
  ],
};
const release: Operation = {
  operation_id: 'o5',
  kind: 'release',
  created_at: at(3),
  entries: [
    { account: 'hold', amount: '-10' },
    { account: 'cash', amount: '10' },
  ],
};

const placed: Bet = { bet_id: 'b1', stake: '10', currency: 'EUR', status: 'BET_STATUS_ACCEPTED', accepted_at: at(0), selections: [{ selection_id: 's1', odds: '1.8', odds_version: '14' }] };

// The entries of a bet on its player's accounts sum to the bet's total,
// whoever settled it; wallet-service has the same test of its own.
describe("a bet's entries sum to its total", () => {
  test.each([
    { name: 'waiting for its result', bet: placed, operations: [hold], total: '0' },
    { name: 'won by the feed', bet: { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '18', result_version: '1' }, operations: [winV1, hold], total: '8' },
    { name: 'lost after a resettlement', bet: { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_LOSE', payout: '0', result_version: '2' }, operations: [loseV2, winV1, hold], total: '-10' },
    { name: 'won by hand', bet: { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '25' }, operations: [byHandWin, hold], total: '15' },
    { name: 'voided before its result', bet: { ...placed, status: 'BET_STATUS_VOIDED', voided_at: at(3) }, operations: [release, hold], total: '0' },
  ])('$name', ({ bet, operations, total }) => {
    expect(betTotal(bet)).toBe(total);
    expect(entriesTotal(operations)).toBe(total);
  });

  test('every entry is a row of its own, oldest operation as given', () => {
    expect(entryRows([hold]).map((row) => `${row.account} ${row.amount}`)).toEqual(['cash -10', 'hold 10']);
  });
});

describe("a bet's latches", () => {
  const money = (amount: string) => `${amount} €`;

  test('a bet that waits shows every latch, set or not', () => {
    const latches = latchesOf(placed, [hold], money);
    expect(latches.map((l) => [l.name, l.at])).toEqual([
      ['accepted_at', formatTime(at(0))],
      ['settled_at', undefined],
      ['voided_at', undefined],
      ['manual_settlement_at', undefined],
    ]);
    expect(latches[0].note).toBe('Коэффициент 1.80, версия линии 14');
  });

  test('each version of the result is a row with the payout it led to', () => {
    const bet: Bet = { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_LOSE', payout: '0', result_version: '2', settled_at: at(5) };
    const latches = latchesOf(bet, [loseV2, winV1, hold], money);
    expect(latches.slice(1, 3)).toEqual([
      { name: 'settled_at', at: formatTime(at(5)), note: 'Результат v1: выплата 18 €' },
      { name: 'settled_at · v2', at: formatTime(at(9)), note: 'Результат v2: выплата 0 €' },
    ]);
  });

  test('a settled bet whose result is not among the entries is no settlement by hand', () => {
    const bet: Bet = { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '18', result_version: '1', settled_at: at(5) };
    expect(latchesOf(bet, [hold], money).find((l) => l.name === 'settled_at')?.note).toBe('Результат v1: выплата 18 €');
  });

  test('a settlement by hand sets its own latch and is no result of the feed', () => {
    const bet: Bet = { ...placed, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '25', settled_at: at(7), manual_settlement_at: at(7) };
    const latches = latchesOf(bet, [byHandWin, hold], money);
    expect(latches.find((l) => l.name === 'settled_at')?.note).toBe('Первый расчёт — вручную');
    expect(latches.at(-1)).toEqual({ name: 'manual_settlement_at', at: formatTime(at(7)), note: 'Вручную: выигрыш, выплата 25 €' });
  });
});

describe('operation names', () => {
  test.each([
    { operation: hold, want: 'Резерв под ставку' },
    { operation: loseV2, want: 'Пересчёт, результат v2' },
    { operation: byHandWin, want: 'Расчёт: выигрыш, вручную' },
  ])('$want', ({ operation, want }) => {
    expect(operationName(operation)).toBe(want);
  });
});
