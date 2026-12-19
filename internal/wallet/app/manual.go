package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// SettleBetManually settles a bet by hand, under the bet's lock as VoidBet
// takes it, in one transaction: the money to the outcome's payout by the
// signed difference to what the bet has paid, or the bet's first
// settlement; the latch manual_settlement_at, and settled_at when the bet
// had no settlement; the outcome, the payout and the bet's next version;
// BetSettlementApplied marked manual, and BalanceChanged when money moved.
// The feed's results that come later are skipped (Settler).
//
// No idempotency key is needed: the latch is set once, a repeat with the
// same outcome answers the bet and moves nothing, and the ledger keeps the
// key "manual:<bet_id>" besides. An unset player is BFF acting for a member
// of the brand's staff.
func (w *Wallet) SettleBetManually(
	ctx context.Context, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID, outcome betting.Outcome,
) (betting.Bet, error) {
	var (
		bet betting.Bet
		op  ledger.Operation
	)
	err := pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		bet, op, err = w.settleManually(ctx, tx, brandID, player, betID, outcome)
		return err
	})
	if err != nil {
		return betting.Bet{}, err
	}
	w.ledger.committedFor(bet, op)
	return bet, nil
}

func (w *Wallet) settleManually(
	ctx context.Context, tx pgx.Tx, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID, outcome betting.Outcome,
) (betting.Bet, ledger.Operation, error) {
	bet, err := lockBet(ctx, tx, brandID, player, betID)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	switch {
	case bet.VoidedAt != nil:
		return betting.Bet{}, ledger.Operation{}, betting.ErrBetVoided
	case bet.ManualAt != nil && bet.Outcome == outcome:
		return bet, ledger.Operation{}, nil
	case bet.ManualAt != nil:
		return betting.Bet{}, ledger.Operation{}, betting.ErrSettledByHandElse
	}

	payout, err := betting.Payout(outcome, bet.Stake.Amount(), bet.Selection.Odds)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, fmt.Errorf("the payout of the bet: %w", err)
	}
	op, err := ledger.SettleManually(ctx, tx, ledger.ManualParams{
		BrandID: bet.BrandID, PlayerID: bet.PlayerID,
		Stake: bet.Stake, Payout: payout, BetID: bet.ID, Settled: bet.SettledAt != nil,
	})
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, fmt.Errorf("move the money of the settlement by hand: %w", err)
	}
	settled, err := store.SettleBetManually(ctx, tx, bet.ID, outcome, payout)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, fmt.Errorf("set the latch manual_settlement_at: %w", err)
	}
	bet.SettledAt, bet.ManualAt, bet.Outcome, bet.Payout = settled.SettledAt, settled.ManualAt, outcome, payout

	applied, err := settlementApplied(w.cfg.Topics.Bets, bet, settled.Version, op, true)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	if err := outbox.Add(ctx, tx, applied); err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	return bet, op, addBalanceChanged(ctx, tx, w.cfg.Topics.Wallet, bet, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_SETTLED)
}
