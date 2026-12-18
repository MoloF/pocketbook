package app

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// GetProfile reads a live player of the brand and writes the read's journal
// row in the same transaction: a read whose row is not written gets no
// answer. The fields are opened after the commit, with the connection given
// back. A player that is not there, or erased, is profile.ErrNotFound.
func (p *Players) GetProfile(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID) (profile.Player, error) {
	var sealed store.Sealed
	err := p.inTx(ctx, func(tx pgx.Tx) error {
		var err error
		sealed, err = p.readOwn(ctx, tx, brandID, playerID)
		return err
	})
	if err != nil {
		return profile.Player{}, err
	}
	player, err := p.openSealed(playerID, sealed)
	if err != nil {
		return profile.Player{}, internal(err)
	}
	return player, nil
}

// readOwn reads a live player of the brand, sealed, and writes the journal
// row of the player reading its own profile, in tx.
func (p *Players) readOwn(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) (store.Sealed, error) {
	sealed, err := store.ReadSealed(ctx, tx, brandID, playerID)
	if err != nil {
		return store.Sealed{}, err
	}
	if p.beforeAccess != nil {
		if err := p.beforeAccess(ctx); err != nil {
			return store.Sealed{}, err
		}
	}
	return sealed, store.RecordAccess(ctx, tx, profile.SelfView(playerID, traceID(ctx)))
}

// SetLimits sets the daily limit of a live player of the brand, decimal text
// or empty for none, and returns the limit in force as the table writes it.
// A limit that is the one in force changes nothing: no version and no
// event. Another one is written with the next version and its PlayerUpdated.
func (p *Players) SetLimits(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID, limit string) (inForce string, err error) {
	err = p.inTx(ctx, func(tx pgx.Tx) error {
		state, changed, err := store.SetLimit(ctx, tx, brandID, playerID, limit)
		if err != nil {
			return err
		}
		if !changed {
			// The limit is the one in force, or the player is not there.
			inForce, err = store.ReadLimit(ctx, tx, brandID, playerID)
			return err
		}
		inForce = state.DailyStake
		return p.publish(ctx, tx, brandID, playerID, state, false)
	})
	return inForce, err
}

// SubmitKYC is the KYC stub: the document is sealed by the player's data key
// and kept, and the KYC status becomes submitted. Other services do not
// know the status, so there is no event. A player that is not there, or
// erased, is profile.ErrNotFound.
func (p *Players) SubmitKYC(ctx context.Context, brandID ids.BrandID, playerID ids.PlayerID, document pii.String) error {
	return p.turns.Run(ctx, func() error {
		wrapped, err := store.ReadKey(ctx, p.pool, brandID, playerID)
		if err != nil {
			return err
		}
		sealed, err := p.sealDocument(playerID, wrapped, document)
		if err != nil {
			return internal(err)
		}
		// A player erased since its key was read keeps no ciphertext: the
		// statement writes only a live player.
		written, err := store.SubmitKYC(ctx, p.pool, brandID, playerID, sealed)
		if err == nil && !written {
			return profile.ErrNotFound
		}
		return err
	})
}
