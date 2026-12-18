package app

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The searches below go by the email's blind index alone: nothing is
// decrypted, and the email never leaves the service. They find a live
// player of the brand whose registration is finished; an unfinished one and
// an erased one, whose index is gone, are profile.ErrNotFound, as is an
// email of nobody.

// FindByEmail is BFF's sign-in: it returns the player of the email.
func (p *Players) FindByEmail(ctx context.Context, brandID ids.BrandID, email pii.String) (ids.PlayerID, error) {
	var playerID ids.PlayerID
	err := p.turns.Run(ctx, func() error {
		var found bool
		var err error
		playerID, found, err = store.FindByEmail(ctx, p.pool, brandID, p.keys.BlindIndex(brandID.String(), email.Reveal()))
		switch {
		case err != nil:
			return fmt.Errorf("player: find by email: %w", err)
		case !found:
			return profile.ErrNotFound
		}
		return nil
	})
	return playerID, err
}

// Search is a staff member's search: the player found is written to the
// journal in the search's transaction, with the staff member's subject and
// role, and the answer is its summary, nothing personal in it. A search that
// finds nobody names nobody, and the journal gets no row.
func (p *Players) Search(ctx context.Context, brandID ids.BrandID, email pii.String, staff profile.Staff) (profile.Summary, error) {
	var summary profile.Summary
	err := p.inTx(ctx, func(tx pgx.Tx) error {
		playerID, found, err := store.FindByEmail(ctx, tx, brandID, p.keys.BlindIndex(brandID.String(), email.Reveal()))
		if err != nil {
			return err
		}
		if !found {
			return profile.ErrNotFound
		}
		if summary, err = store.ReadSummary(ctx, tx, brandID, playerID); err != nil {
			return err
		}
		return store.RecordAccess(ctx, tx, staff.Searched(playerID, traceID(ctx)))
	})
	return summary, err
}

// PlayerPage names a page of a brand's players, the newest first: those
// registered after the player AfterID at AfterAt, Limit at most.
type PlayerPage struct {
	BrandID ids.BrandID
	AfterAt time.Time
	AfterID ids.PlayerID
	Limit   int32
}

// ListPlayers returns a page of the brand's live players whose registration
// is finished, the newest first, without personal data: nothing is
// decrypted, and the journal gets no row. It waits for its turn, as every
// operation that reads the database.
func (p *Players) ListPlayers(ctx context.Context, page PlayerPage) ([]profile.Summary, error) {
	query := store.PlayerPage{BrandID: page.BrandID, AfterAt: page.AfterAt, AfterID: page.AfterID, Limit: page.Limit}
	var summaries []profile.Summary
	err := p.turns.Run(ctx, func() error {
		var err error
		summaries, err = store.ListPlayers(ctx, p.pool, query)
		return err
	})
	return summaries, err
}
