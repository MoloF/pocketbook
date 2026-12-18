package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// RecordLogin links a live player to its user; the player's later link
// replaces it. recorded is false for an erased player and one
// that is not there. A user linked to another player is
// profile.ErrLoginTaken.
func RecordLogin(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID, login profile.Login) (recorded bool, err error) {
	rows, err := queries.RecordLogin(ctx, db, playerdb.RecordLoginParams{
		Issuer: login.Issuer, UserID: login.UserID, PlayerID: playerID.UUID, BrandID: brandID.UUID,
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.ConstraintName == loginIndex {
		return false, profile.ErrLoginTaken
	}
	return rows > 0, err
}

// FindLogin returns a player's link to its user, the player live or erased;
// nil when none is recorded.
func FindLogin(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (*profile.Login, error) {
	row, err := queries.GetLogin(ctx, db, playerdb.GetLoginParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &profile.Login{Issuer: row.Issuer, UserID: row.UserID}, nil
}
