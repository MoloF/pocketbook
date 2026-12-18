package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store/settlementdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// LatestVersion returns the latest version of the market's result that is
// kept, 0 when there is none.
func LatestVersion(ctx context.Context, db DB, marketID ids.MarketID) (int64, error) {
	return queries.LatestResultVersion(ctx, db, marketID.UUID)
}

// InsertResult keeps the version with its job; a version kept already
// inserts nothing.
func InsertResult(ctx context.Context, db DB, res settle.Result) error {
	_, err := queries.InsertResult(ctx, db, settlementdb.InsertResultParams{
		MarketID: res.MarketID.UUID,
		Version:  res.Version,
		EventID:  res.MatchID.UUID,
	})
	return err
}

// WriteSelection writes the outcome a version of the market's result gives
// the selection on its row, only over an older version or over a row a bet
// made without one.
func WriteSelection(ctx context.Context, db DB, marketID ids.MarketID, version int64, selectionID ids.SelectionID, outcome settle.Outcome) error {
	return queries.ApplySelectionResult(ctx, db, settlementdb.ApplySelectionResultParams{
		SelectionID:   selectionID.UUID,
		MarketID:      marketID.UUID,
		ResultVersion: version,
		Outcome:       string(outcome),
	})
}

// SelectionResults returns the results the selections' rows carry now; a
// selection without one is missing from the answer.
func SelectionResults(ctx context.Context, db DB, selectionIDs []ids.SelectionID) ([]settle.SelectionResult, error) {
	params := make([]uuid.UUID, len(selectionIDs))
	for i, id := range selectionIDs {
		params[i] = id.UUID
	}
	rows, err := queries.ListSelectionResults(ctx, db, params)
	if err != nil {
		return nil, err
	}
	kept := make([]settle.SelectionResult, len(rows))
	for i, row := range rows {
		kept[i] = settle.SelectionResult{SelectionID: ids.SelectionID{UUID: row.SelectionID}, Version: row.ResultVersion, Outcome: settle.Outcome(row.Outcome)}
	}
	return kept, nil
}

// Cursor is the last bet a job has settled, in the order (selection, bet).
// The zero Cursor lies before every bet: no id is the zero UUID.
type Cursor struct {
	SelectionID ids.SelectionID
	BetID       ids.BetID
}

// Job is how far the job of a version has got.
type Job struct {
	After Cursor
	Done  bool
}

// GetJob reads the job of the market's version.
func GetJob(ctx context.Context, db DB, marketID ids.MarketID, version int64) (Job, error) {
	row, err := queries.GetJob(ctx, db, settlementdb.GetJobParams{MarketID: marketID.UUID, Version: version})
	if err != nil {
		return Job{}, err
	}
	return Job{
		After: Cursor{SelectionID: ids.SelectionID{UUID: row.AfterSelectionID.UUID}, BetID: ids.BetID{UUID: row.AfterBetID.UUID}},
		Done:  row.DoneAt != nil,
	}, nil
}

// PageBet is a bet a page of a job settles, with the outcome its
// selection's row carries.
type PageBet struct {
	Bet         settle.Bet
	SelectionID ids.SelectionID
	Outcome     settle.Outcome
}

// BetsToSettle returns up to size bets of the selections whose rows carry
// the market's version, after the cursor in the order (selection, bet),
// voided bets left out.
func BetsToSettle(ctx context.Context, db DB, marketID ids.MarketID, version int64, after Cursor, size int) ([]PageBet, error) {
	rows, err := queries.ListBetsToSettle(ctx, db, settlementdb.ListBetsToSettleParams{
		MarketID:         marketID.UUID,
		Version:          version,
		AfterSelectionID: after.SelectionID.UUID,
		AfterBetID:       after.BetID.UUID,
		PageSize:         int32(size),
	})
	if err != nil {
		return nil, err
	}
	bets := make([]PageBet, len(rows))
	for i, row := range rows {
		stake, err := money.New(row.Stake, row.Currency)
		if err != nil {
			return nil, fmt.Errorf("the bet %s: %w", row.BetID, err)
		}
		bets[i] = PageBet{
			Bet: settle.Bet{
				ID:       ids.BetID{UUID: row.BetID},
				BrandID:  ids.BrandID{UUID: row.BrandID},
				PlayerID: ids.PlayerID{UUID: row.PlayerID},
				Stake:    stake,
				Odds:     row.Odds,
			},
			SelectionID: ids.SelectionID{UUID: row.SelectionID},
			Outcome:     settle.Outcome(row.Outcome),
		}
	}
	return bets, nil
}

// AdvanceJob moves the job's cursor to the last bet it has settled.
func AdvanceJob(ctx context.Context, db DB, marketID ids.MarketID, version int64, to Cursor) error {
	return queries.AdvanceJob(ctx, db, settlementdb.AdvanceJobParams{
		MarketID:         marketID.UUID,
		Version:          version,
		AfterSelectionID: uuid.NullUUID{UUID: to.SelectionID.UUID, Valid: true},
		AfterBetID:       uuid.NullUUID{UUID: to.BetID.UUID, Valid: true},
	})
}

// FinishJob sets the job's done_at.
func FinishJob(ctx context.Context, db DB, marketID ids.MarketID, version int64) error {
	return queries.FinishJob(ctx, db, settlementdb.FinishJobParams{MarketID: marketID.UUID, Version: version})
}
