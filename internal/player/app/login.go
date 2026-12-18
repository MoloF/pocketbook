package app

import (
	"context"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// RecordLogin links a live player of the brand to its user at the identity
// provider, which BFF has just made: a repeat of the sign-up and the erasure
// reach the user by it, without a search of the realm. A later link of the
// player replaces it. An erased player, or one that is not there, is
// profile.ErrNotFound; a user linked to another player
// profile.ErrLoginTaken.
func (p *Players) RecordLogin(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID, login profile.Login) error {
	return p.turns.Run(ctx, func() error {
		recorded, err := store.RecordLogin(ctx, p.pool, brandID, playerID, login)
		if err == nil && !recorded {
			return profile.ErrNotFound
		}
		return err
	})
}

// FinishRegistration finishes a live player's registration in the brand
// once BFF has made its login: from then on its email finds it, and its
// key's hash is gone. A finished registration gets the same answer; an
// erased player, or one that is not there, is profile.ErrNotFound.
func (p *Players) FinishRegistration(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID) error {
	return p.turns.Run(ctx, func() error {
		finished, err := store.FinishRegistration(ctx, p.pool, brandID, playerID)
		if err != nil || finished {
			return err
		}
		// Finished before, or not there to finish.
		return store.Registered(ctx, p.pool, brandID, playerID)
	})
}
