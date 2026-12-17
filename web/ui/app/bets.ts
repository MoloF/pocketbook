// A bet as BFF gives it (bet.v1.Bet in contract JSON) and what the screens
// show of it. Enums come as their names, int64 as strings, and zero fields
// are left out.

import type { Status } from './components/StatusBadge/StatusBadge.tsx';

export type Bet = {
  bet_id: string;
  player_id?: string;
  selections?: { selection_id: string; odds: string; odds_version?: string }[];
  stake: string;
  currency: string;
  status?: string;
  outcome?: string;
  payout?: string;
  result_version?: string;
  accepted_at?: string;
  settled_at?: string;
  voided_at?: string;
  manual_settlement_at?: string;
};

// statusOf follows the status wallet-service projects from the latches and
// the outcome of the bet's result (MEC-BET-STATUS); the web layer adds no
// rule of its own. A void result returns the stake, as voiding the bet
// does, and a result past version 1 shows the bet settled again.
export function statusOf(bet: Bet): Status {
  switch (bet.status) {
    case 'BET_STATUS_VOIDED':
      return 'voided';
    case 'BET_STATUS_SETTLED':
      if (bet.outcome === 'OUTCOME_VOID') {
        return 'voided';
      }
      if (bet.result_version !== undefined && bet.result_version !== '1') {
        return 'resettled';
      }
      return bet.outcome === 'OUTCOME_WIN' ? 'won' : 'lost';
    default:
      return 'accepted';
  }
}

// payoutOf is what a bet pays its player: nothing while it waits for a
// result, the stake once voided. A void cancels the settlement before it,
// and the payout field keeps that settlement's payout.
export function payoutOf(bet: Bet): string | undefined {
  switch (bet.status) {
    case 'BET_STATUS_VOIDED':
      return bet.stake;
    case 'BET_STATUS_SETTLED':
      return bet.payout ?? '0';
    default:
      return undefined;
  }
}
