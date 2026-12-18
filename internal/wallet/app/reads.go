package app

import (
	"context"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The reads below take no lock and write nothing. An unset player is BFF
// acting for a member of the brand's staff.

// GetBet returns a bet of the brand, of the player when one is named.
func (w *Wallet) GetBet(ctx context.Context, brandID ids.BrandID, player *ids.PlayerID, betID ids.BetID) (betting.Bet, error) {
	bet, found, err := store.GetBet(ctx, w.pool, brandID, player, betID)
	if err != nil {
		return betting.Bet{}, err
	}
	if !found {
		return betting.Bet{}, betting.ErrNoSuchBet
	}
	return bet, nil
}

// BetPage names a page of bets. It is the store's, named here for the
// transport, which does not reach the store.
type BetPage = store.BetPage

// ListBets returns a page of bets, the newest first.
func (w *Wallet) ListBets(ctx context.Context, page BetPage) ([]betting.Bet, error) {
	return store.ListBets(ctx, w.pool, page)
}

// Balances returns the player's balance in every currency it has had money
// in.
func (w *Wallet) Balances(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID) ([]ledger.Balance, error) {
	return ledger.Balances(ctx, w.pool, brandID, playerID)
}

// Balance returns the player's balance in the currency: zero before the
// first operation in it.
func (w *Wallet) Balance(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID, currency money.Currency) (ledger.Balance, error) {
	return ledger.BalanceOf(ctx, w.pool, brandID, playerID, currency)
}
