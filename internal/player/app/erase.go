package app

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// eraseAttempts is how many times Erase looks at the player's row: a
// Register that commits between its statements is seen the next time.
const eraseAttempts = 3

// Erase destroys the player's data key and blind index, clears its
// ciphertexts and keeps its row as a tombstone, with the next version and
// PlayerUpdated deleted in the outbox: crypto-shredding. Bets and the ledger
// keep the player by its id, and nothing of them changes.
//
// It answers the player's link to its user, which BFF removes from the
// realm next; nil when none was recorded.
//
// A repeat gets the same answer and writes no event. A player that never
// registered gets a tombstone of version 1 and its event, so that a later
// Register is refused. A player of another brand is profile.ErrNotFound, and
// one that keeps being registered under the erasure profile.ErrRegistering.
func (p *Players) Erase(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID) (*profile.Login, error) {
	var login *profile.Login
	err := p.turns.Run(ctx, func() error {
		if err := p.eraseRetrying(ctx, brandID, playerID); err != nil {
			return err
		}
		// The link outlives the erasure: BFF removes its user next, and a
		// repeat gets it again.
		var err error
		login, err = store.FindLogin(ctx, p.pool, brandID, playerID)
		return err
	})
	return login, err
}

// eraseRetrying runs the erasure's transaction until it is not told to try
// again, eraseAttempts times at most.
func (p *Players) eraseRetrying(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID) error {
	for range eraseAttempts {
		again := false
		err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
			var err error
			again, err = p.erase(ctx, tx, brandID, playerID)
			return err
		})
		if err != nil || !again {
			return err
		}
	}
	return profile.ErrRegistering
}

// erase erases the player in tx: a live one of the brand, or none into a
// tombstone. again tells that a registration committed after the erasure's
// first statement began, and the next attempt sees it.
func (p *Players) erase(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) (again bool, err error) {
	erased, err := p.eraseLive(ctx, tx, brandID, playerID)
	if err != nil || erased {
		return false, err
	}
	existing, found, err := store.FindExisting(ctx, tx, playerID)
	switch {
	case err != nil:
		return false, err
	case !found:
		return p.bury(ctx, tx, brandID, playerID)
	case existing.BrandID != brandID:
		return false, profile.ErrNotFound
	}
	return !existing.Erased, nil
}

// bury writes the tombstone of a player that never registered, with its
// event. again tells that the player_id got a row since the erasure looked.
func (p *Players) bury(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) (again bool, err error) {
	inserted, err := store.InsertTombstone(ctx, tx, brandID, playerID)
	if err != nil {
		return false, err
	}
	if !inserted {
		return true, nil
	}
	return false, p.publish(ctx, tx, brandID, playerID, profile.State{Status: profile.StatusActive, Version: 1}, true)
}

// eraseLive erases a live player of the brand in tx: its ciphertexts, its
// key and its index go, and PlayerUpdated deleted with the next version goes
// to the outbox. erased is false when the brand has no such live player.
func (p *Players) eraseLive(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) (erased bool, err error) {
	state, erased, err := store.Erase(ctx, tx, brandID, playerID)
	if err != nil || !erased {
		return false, err
	}
	if err := store.DeleteKey(ctx, tx, playerID); err != nil {
		return false, err
	}
	if err := store.DeleteIndex(ctx, tx, playerID); err != nil {
		return false, err
	}
	return true, p.publish(ctx, tx, brandID, playerID, state, true)
}
