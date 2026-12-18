package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Sealed is a live player as the table keeps it: the name and the email
// sealed by the data key, and the key wrapped by the master key.
type Sealed struct {
	Status     profile.Status
	KYC        profile.KYC
	Currency   money.Currency
	DailyStake string
	FullName   []byte
	Email      []byte
	Wrapped    []byte
}

// ReadSealed reads a live player with its wrapped key; one that is not
// there, or erased, is profile.ErrNotFound.
func ReadSealed(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (Sealed, error) {
	row, err := queries.GetProfile(ctx, db, playerdb.GetProfileParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	if err != nil {
		return Sealed{}, notFound(err)
	}
	currency, err := money.ParseCurrency(row.Currency)
	if err != nil {
		return Sealed{}, err
	}
	return Sealed{
		Status:     profile.Status(row.Status),
		KYC:        profile.KYC(row.KycStatus),
		Currency:   currency,
		DailyStake: row.DailyStake,
		FullName:   row.FullName,
		Email:      row.Email,
		Wrapped:    row.Wrapped,
	}, nil
}

// ReadKey reads a live player's wrapped data key; one that is not there, or
// erased, is profile.ErrNotFound.
func ReadKey(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) ([]byte, error) {
	wrapped, err := queries.GetKey(ctx, db, playerdb.GetKeyParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return wrapped, notFound(err)
}

// SubmitKYC keeps a live player's sealed document and marks its KYC
// submitted. written is false when there is no such live player, one
// erased since its key was read too.
func SubmitKYC(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID, document []byte) (written bool, err error) {
	rows, err := queries.SubmitKyc(ctx, db, playerdb.SubmitKycParams{DocumentNumber: document, PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return rows > 0, err
}

// SetLimit sets a live player's daily limit, decimal text or empty for
// none, with the next version, and returns the state it wrote. changed is
// false when the limit is the one in force, compared as a number, or the
// player is not there.
func SetLimit(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID, limit string) (state profile.State, changed bool, err error) {
	row, err := queries.SetLimits(ctx, db, playerdb.SetLimitsParams{
		DailyStake: pgtype.Text{String: limit, Valid: limit != ""},
		PlayerID:   playerID.UUID,
		BrandID:    brandID.UUID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return profile.State{}, false, nil
	}
	if err != nil {
		return profile.State{}, false, err
	}
	currency, err := money.ParseCurrency(row.Currency)
	if err != nil {
		return profile.State{}, false, err
	}
	return profile.State{Status: profile.Status(row.Status), Currency: currency, DailyStake: row.DailyStake, Version: row.Version}, true, nil
}

// ReadLimit reads a live player's daily limit, empty for none; one that is
// not there, or erased, is profile.ErrNotFound.
func ReadLimit(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (string, error) {
	limit, err := queries.GetLimits(ctx, db, playerdb.GetLimitsParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	return limit, notFound(err)
}
