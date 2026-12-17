package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
)

// FindByEmail finds the player whose registration is finished by its email's
// blind index alone; found is false when there is none.
func FindByEmail(ctx context.Context, db DB, brandID uuid.UUID, index []byte) (playerID uuid.UUID, found bool, err error) {
	playerID, err = queries.FindByEmailIndex(ctx, db, playerdb.FindByEmailIndexParams{BrandID: brandID, EmailHmac: index})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, err
	}
	return playerID, true, nil
}

// ReadSummary reads a live player whose registration is finished, nothing
// personal; profile.ErrNotFound when there is none.
func ReadSummary(ctx context.Context, db DB, brandID, playerID uuid.UUID) (profile.Summary, error) {
	row, err := queries.GetSummary(ctx, db, playerdb.GetSummaryParams{PlayerID: playerID, BrandID: brandID})
	if err != nil {
		return profile.Summary{}, notFound(err)
	}
	return summaryOf(playerdb.ListPlayersRow(row)), nil
}

// PlayerPage names a page of a brand's players, the newest first: those
// after the given one, at most Limit of them.
type PlayerPage struct {
	BrandID uuid.UUID
	AfterAt time.Time
	AfterID uuid.UUID
	Limit   int32
}

// ListPlayers reads a page of the brand's live players whose registration is
// finished, nothing personal.
func ListPlayers(ctx context.Context, db DB, page PlayerPage) ([]profile.Summary, error) {
	rows, err := queries.ListPlayers(ctx, db, playerdb.ListPlayersParams{
		BrandID: page.BrandID, AfterCreatedAt: page.AfterAt, AfterPlayerID: page.AfterID, PageSize: page.Limit,
	})
	if err != nil {
		return nil, err
	}
	summaries := make([]profile.Summary, len(rows))
	for i, row := range rows {
		summaries[i] = summaryOf(row)
	}
	return summaries, nil
}

func summaryOf(row playerdb.ListPlayersRow) profile.Summary {
	return profile.Summary{
		ID:         row.PlayerID,
		Status:     profile.Status(row.Status),
		Currency:   row.Currency,
		KYC:        profile.KYC(row.KycStatus),
		DailyStake: row.DailyStake,
		CreatedAt:  row.CreatedAt,
	}
}
