package app

import (
	"context"
	"crypto/subtle"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// Registration is a sign-up as the transport read it.
type Registration struct {
	BrandID  ids.BrandID
	PlayerID ids.PlayerID
	FullName pii.String
	// Email is trimmed of the spaces around it; its case is kept.
	Email    pii.String
	Currency money.Currency
	// Key is the sign-up's Idempotency-Key; only its hash is kept.
	Key string
}

// Registered is what a registration answers: the player as written, or the
// one an earlier call with the same key wrote, with its login when one is
// recorded.
type Registered struct {
	Player profile.Player
	Login  *profile.Login
}

// repeat is the unfinished registration a call repeats, read in its
// transaction: the player sealed, and its login.
type repeat struct {
	playerID ids.PlayerID
	sealed   store.Sealed
	login    *profile.Login
}

// Register makes the player active at version 1, with its name and email
// sealed by a new data key, the blind index of the email and PlayerUpdated
// in the outbox. The registration stays unfinished until FinishRegistration:
// BFF makes the player's login in between, and until then the email finds
// nobody. A new registration is answered as written: nothing is decrypted.
//
// The brand's email decides what else the call does:
//   - held by an unfinished registration under the same key: the call
//     repeats the sign-up that made it, and answers its player, read with
//     its journal row, for BFF to make that player_id's login;
//   - held by an unfinished registration of another key that has outlived
//     SignupTTL: that player is erased as Erase erases it, and the email is
//     registered anew;
//   - held otherwise: profile.ErrEmailTaken.
//
// A registered player_id is profile.ErrPlayerExists, an erased one
// profile.ErrPlayerErased.
func (p *Players) Register(ctx context.Context, r Registration) (Registered, error) {
	sealed, err := p.sealRegistration(r)
	if err != nil {
		return Registered{}, internal(err)
	}
	var repeated *repeat
	err = p.inTx(ctx, func(tx pgx.Tx) error {
		var err error
		repeated, err = p.register(ctx, tx, r, sealed)
		return err
	})
	if err != nil {
		return Registered{}, err
	}
	if repeated == nil {
		return Registered{Player: profile.Player{
			ID:       r.PlayerID,
			FullName: r.FullName,
			Email:    r.Email,
			Status:   profile.StatusActive,
			Currency: r.Currency,
			KYC:      profile.KYCNotSubmitted,
		}}, nil
	}
	player, err := p.openSealed(repeated.playerID, repeated.sealed)
	if err != nil {
		return Registered{}, internal(err)
	}
	return Registered{Player: player, Login: repeated.login}, nil
}

// register writes the registration in tx, or reads the one the call
// repeats.
func (p *Players) register(ctx context.Context, tx pgx.Tx, r Registration, sealed sealedRegistration) (*repeat, error) {
	holder, held, err := store.LockEmailHolder(ctx, tx, r.BrandID, sealed.index, p.cfg.SignupTTL)
	if err != nil {
		return nil, err
	}
	if held {
		switch {
		case !holder.Finished && subtle.ConstantTimeCompare(holder.KeyHash, sealed.player.KeyHash) == 1:
			return p.readRepeat(ctx, tx, r.BrandID, holder.PlayerID)
		case !holder.Finished && holder.Expired:
			if err := p.eraseHeld(ctx, tx, r.BrandID, holder.PlayerID); err != nil {
				return nil, err
			}
		default:
			return nil, profile.ErrEmailTaken
		}
	}
	return nil, p.insert(ctx, tx, r.BrandID, sealed)
}

// readRepeat reads the unfinished registration a call repeats, its login
// and its player, with the player's journal row: the answer opens its
// fields.
func (p *Players) readRepeat(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) (*repeat, error) {
	login, err := store.FindLogin(ctx, tx, brandID, playerID)
	if err != nil {
		return nil, err
	}
	sealed, err := p.readOwn(ctx, tx, brandID, playerID)
	if err != nil {
		return nil, err
	}
	return &repeat{playerID: playerID, sealed: sealed, login: login}, nil
}

// eraseHeld erases the expired registration that holds the email, which tx
// has locked.
func (p *Players) eraseHeld(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID) error {
	erased, err := p.eraseLive(ctx, tx, brandID, playerID)
	if err == nil && !erased {
		return profile.ErrNotFound
	}
	return err
}

// insert writes the new player, its wrapped key, its email's blind index and
// PlayerUpdated. The unique index of the brand's emails refuses an email a
// registration committed since the lock found it free.
func (p *Players) insert(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, sealed sealedRegistration) error {
	playerID := sealed.player.PlayerID
	inserted, err := store.InsertPlayer(ctx, tx, sealed.player)
	if err != nil {
		return err
	}
	if !inserted {
		return refuseExisting(ctx, tx, playerID)
	}
	if err := store.InsertKey(ctx, tx, playerID, sealed.wrapped); err != nil {
		return err
	}
	if err := store.InsertIndex(ctx, tx, brandID, playerID, sealed.index); err != nil {
		return err
	}
	return p.publish(ctx, tx, brandID, playerID, profile.State{Status: profile.StatusActive, Currency: sealed.player.Currency, Version: 1}, false)
}

// refuseExisting refuses a registration whose player_id has a row: erased,
// or registered.
func refuseExisting(ctx context.Context, tx pgx.Tx, playerID ids.PlayerID) error {
	existing, found, err := store.FindExisting(ctx, tx, playerID)
	switch {
	case err != nil:
		return err
	case !found:
		return profile.ErrNotFound
	case existing.Erased:
		return profile.ErrPlayerErased
	}
	return profile.ErrPlayerExists
}
