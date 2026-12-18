package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// FindByEmail finds the player whose registration is finished by its email's
// blind index alone; found is false when there is none.
func FindByEmail(ctx context.Context, db DB, brandID ids.BrandID, index []byte) (playerID ids.PlayerID, found bool, err error) {
	id, err := queries.FindByEmailIndex(ctx, db, playerdb.FindByEmailIndexParams{BrandID: brandID.UUID, EmailHmac: index})
	if errors.Is(err, pgx.ErrNoRows) {
		return ids.PlayerID{}, false, nil
	}
	if err != nil {
		return ids.PlayerID{}, false, err
	}
	return ids.PlayerID{UUID: id}, true, nil
}

// ReadSummary reads a live player whose registration is finished, nothing
// personal; profile.ErrNotFound when there is none.
func ReadSummary(ctx context.Context, db DB, brandID ids.BrandID, playerID ids.PlayerID) (profile.Summary, error) {
	row, err := queries.GetSummary(ctx, db, playerdb.GetSummaryParams{PlayerID: playerID.UUID, BrandID: brandID.UUID})
	if err != nil {
		return profile.Summary{}, notFound(err)
	}
	return summaryOf(playerdb.ListPlayersRow(row))
}

// PlayerPage names a page of a brand's players, the newest first: those
// after the given one, at most Limit of them.
type PlayerPage struct {
	BrandID ids.BrandID
	AfterAt time.Time
	AfterID ids.PlayerID
	Limit   int32
}

// ListPlayers reads a page of the brand's live players whose registration is
// finished, nothing personal.
func ListPlayers(ctx context.Context, db DB, page PlayerPage) ([]profile.Summary, error) {
	rows, err := queries.ListPlayers(ctx, db, playerdb.ListPlayersParams{
		BrandID: page.BrandID.UUID, AfterCreatedAt: page.AfterAt, AfterPlayerID: page.AfterID.UUID, PageSize: page.Limit,
	})
	if err != nil {
		return nil, err
	}
	summaries := make([]profile.Summary, len(rows))
	for i, row := range rows {
		if summaries[i], err = summaryOf(row); err != nil {
			return nil, err
		}
	}
	return summaries, nil
}

func summaryOf(row playerdb.ListPlayersRow) (profile.Summary, error) {
	currency, err := money.ParseCurrency(row.Currency)
	if err != nil {
		return profile.Summary{}, fmt.Errorf("the player %s: %w", row.PlayerID, err)
	}
	return profile.Summary{
		ID:         ids.PlayerID{UUID: row.PlayerID},
		Status:     profile.Status(row.Status),
		Currency:   currency,
		KYC:        profile.KYC(row.KycStatus),
		DailyStake: row.DailyStake,
		CreatedAt:  row.CreatedAt,
	}, nil
}
