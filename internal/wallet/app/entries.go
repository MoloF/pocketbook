package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// EntriesQuery names a page of the ledger's operations: a bet's, or the
// player's when no bet is named.
type EntriesQuery struct {
	BrandID ids.BrandID
	Player  *ids.PlayerID
	BetID   *ids.BetID
	// After is the last operation of the page before; uuid.Max for the
	// first page.
	After ids.OperationID
	Limit int32
}

// ListEntries returns a page of the ledger's operations with their entries
// on the player's accounts, the newest first. A bet must be the brand's,
// and the player's when one is named: a player reads its own bets' entries,
// a member of staff any bet's of the brand. Without a bet the operations
// are the player's, which only staff asks for: BFF decides who may.
func (w *Wallet) ListEntries(ctx context.Context, q EntriesQuery) ([]ledger.OperationView, error) {
	params := ledger.OperationsParams{BrandID: q.BrandID, After: q.After, Limit: q.Limit}
	if q.Player != nil {
		params.PlayerID = *q.Player
	}
	if q.BetID != nil {
		bet, err := w.GetBet(ctx, q.BrandID, q.Player, *q.BetID)
		if err != nil {
			return nil, err
		}
		params.PlayerID, params.BetID = bet.PlayerID, q.BetID
	}
	operations, err := ledger.Operations(ctx, w.pool, params)
	if errors.Is(err, ledger.ErrNotAPlayer) {
		return nil, &betting.ArgumentError{Reason: fmt.Sprintf("player_id %s is no player", params.PlayerID)}
	}
	return operations, err
}
