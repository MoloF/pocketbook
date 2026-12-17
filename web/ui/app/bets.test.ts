// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { payoutOf, statusOf } from './bets.ts';

// The status of a bet comes from BFF: the status wallet-service projects
// from the latches and the outcome of its result (MEC-BET-STATUS).
describe('the status of a bet', () => {
  const bet = { bet_id: 'b1', stake: '10', currency: 'EUR' };
  test.each([
    { name: 'accepted', bet: { status: 'BET_STATUS_ACCEPTED' }, want: 'accepted' },
    { name: 'won', bet: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '19.5', result_version: '1' }, want: 'won' },
    { name: 'lost', bet: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_LOSE', result_version: '1' }, want: 'lost' },
    // A void of the result pays the stake back: it is no win.
    { name: 'void of the result', bet: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_VOID', payout: '10', result_version: '1' }, want: 'voided' },
    { name: 'voided by the staff', bet: { status: 'BET_STATUS_VOIDED', payout: '10' }, want: 'voided' },
    { name: 'settled again', bet: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_LOSE', result_version: '2' }, want: 'resettled' },
  ])('$name', ({ bet: fields, want }) => {
    expect(statusOf({ ...bet, ...fields })).toBe(want);
  });
});

describe('the payout of a bet', () => {
  const bet = { bet_id: 'b1', stake: '10', currency: 'EUR' };
  test.each([
    { name: 'none while it waits', fields: { status: 'BET_STATUS_ACCEPTED' }, want: undefined },
    { name: 'its result once settled', fields: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '25' }, want: '25' },
    { name: 'zero when lost', fields: { status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_LOSE' }, want: '0' },
    { name: 'the stake when voided before a result', fields: { status: 'BET_STATUS_VOIDED' }, want: '10' },
    // The void cancelled the win; BFF still carries its payout.
    { name: 'the stake when voided after a win', fields: { status: 'BET_STATUS_VOIDED', outcome: 'OUTCOME_WIN', payout: '25' }, want: '10' },
  ])('$name', ({ fields, want }) => {
    expect(payoutOf({ ...bet, ...fields })).toBe(want);
  });
});
