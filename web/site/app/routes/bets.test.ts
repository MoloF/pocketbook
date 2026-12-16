// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { statusOf } from './bets.tsx';

// The status of a bet comes from BFF: the status wallet-service projects
// from the latches and the outcome of its result (MEC-BET-STATUS).
describe('the status of a bet on «Мои ставки»', () => {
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
