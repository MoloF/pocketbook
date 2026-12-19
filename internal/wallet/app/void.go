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

// VoidBet returns a bet to its player in one transaction: the latch
// voided_at, the money, BetVoided and BalanceChanged. A bet not settled has
// its hold released; a settled one gets the ledger's void, which brings
// what the bet has paid to its stake, and results that come later move no
// money. A voided bet is answered as it is, so a repeat moves nothing.
//
// An unset player is BFF acting for a member of the brand's staff.
func (w *Wallet) VoidBet(ctx context.Context, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID) (betting.Bet, error) {
	var (
		bet betting.Bet
		op  ledger.Operation
	)
	err := pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		bet, op, err = w.void(ctx, tx, brandID, player, betID)
		return err
	})
	if err != nil {
		return betting.Bet{}, err
	}
	w.ledger.committedFor(bet, op)
	return bet, nil
}

func (w *Wallet) void(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID) (betting.Bet, ledger.Operation, error) {
	bet, err := lockBet(ctx, tx, brandID, player, betID)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	if bet.VoidedAt != nil {
		return bet, ledger.Operation{}, nil
	}

	var op ledger.Operation
	if bet.SettledAt == nil {
		op, err = ledger.Release(ctx, tx, ledger.ReleaseParams{
			BrandID: bet.BrandID, PlayerID: bet.PlayerID, Stake: bet.Stake, BetID: bet.ID,
		})
	} else {
		op, err = ledger.Void(ctx, tx, ledger.VoidParams{
			BrandID: bet.BrandID, PlayerID: bet.PlayerID, Currency: bet.Stake.Currency(), BetID: bet.ID,
		})
	}
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, fmt.Errorf("return the money of the bet: %w", err)
	}
	version, voidedAt, err := store.VoidBet(ctx, tx, bet.ID)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, fmt.Errorf("set the latch voided_at: %w", err)
	}
	bet.VoidedAt = voidedAt

	voided, err := betVoided(w.cfg.Topics.Bets, bet, version)
	if err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	if err := outbox.Add(ctx, tx, voided); err != nil {
		return betting.Bet{}, ledger.Operation{}, err
	}
	return bet, op, addBalanceChanged(ctx, tx, w.cfg.Topics.Wallet, bet, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_VOIDED)
}

// lockBet locks the bet's row for the void and the settlement by hand: they
// and the feed's settlements of one bet go one after the other, each
// reading what the one before it left. A bet of another brand, or of
// another player when one is named, is no such bet.
func lockBet(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID) (betting.Bet, error) {
	bet, found, err := store.LockBet(ctx, tx, betID)
	if err != nil {
		return betting.Bet{}, fmt.Errorf("lock the bet: %w", err)
	}
	if !found || bet.BrandID != brandID || (player != nil && bet.PlayerID != *player) {
		return betting.Bet{}, betting.ErrNoSuchBet
	}
	return bet, nil
}
