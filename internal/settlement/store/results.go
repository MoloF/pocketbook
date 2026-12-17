package store

import (
	"context"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store/settlementdb"
)

// LatestVersion returns the latest version of the market's result that is
// kept, 0 when there is none.
func LatestVersion(ctx context.Context, db DB, marketID uuid.UUID) (int64, error) {
	return queries.LatestResultVersion(ctx, db, marketID)
}

// InsertResult keeps the version with its job; a version kept already
// inserts nothing.
func InsertResult(ctx context.Context, db DB, res settle.Result) error {
	_, err := queries.InsertResult(ctx, db, settlementdb.InsertResultParams{
		MarketID: res.MarketID,
		Version:  res.Version,
		EventID:  res.MatchID,
	})
	return err
}

// WriteSelection writes the outcome a version of the market's result gives
// the selection on its row, only over an older version or over a row a bet
// made without one.
func WriteSelection(ctx context.Context, db DB, marketID uuid.UUID, version int64, selectionID uuid.UUID, outcome settle.Outcome) error {
	return queries.ApplySelectionResult(ctx, db, settlementdb.ApplySelectionResultParams{
		SelectionID:   selectionID,
		MarketID:      marketID,
		ResultVersion: version,
		Outcome:       string(outcome),
	})
}

// SelectionResults returns the results the selections' rows carry now; a
// selection without one is missing from the answer.
func SelectionResults(ctx context.Context, db DB, selectionIDs []uuid.UUID) ([]settle.SelectionResult, error) {
	rows, err := queries.ListSelectionResults(ctx, db, selectionIDs)
	if err != nil {
		return nil, err
	}
	kept := make([]settle.SelectionResult, len(rows))
	for i, row := range rows {
		kept[i] = settle.SelectionResult{SelectionID: row.SelectionID, Version: row.ResultVersion, Outcome: settle.Outcome(row.Outcome)}
	}
	return kept, nil
}

// Cursor is the last bet a job has settled, in the order (selection, bet).
// The zero Cursor lies before every bet: no id is the zero UUID.
type Cursor struct {
	SelectionID uuid.UUID
	BetID       uuid.UUID
}

// Job is how far the job of a version has got.
type Job struct {
	After Cursor
	Done  bool
}

// GetJob reads the job of the market's version.
func GetJob(ctx context.Context, db DB, marketID uuid.UUID, version int64) (Job, error) {
	row, err := queries.GetJob(ctx, db, settlementdb.GetJobParams{MarketID: marketID, Version: version})
	if err != nil {
		return Job{}, err
	}
	return Job{
		After: Cursor{SelectionID: row.AfterSelectionID.UUID, BetID: row.AfterBetID.UUID},
		Done:  row.DoneAt != nil,
	}, nil
}

// PageBet is a bet a page of a job settles, with the outcome its
// selection's row carries.
type PageBet struct {
	Bet         settle.Bet
	SelectionID uuid.UUID
	Outcome     settle.Outcome
}

// BetsToSettle returns up to size bets of the selections whose rows carry
// the market's version, after the cursor in the order (selection, bet),
// voided bets left out.
func BetsToSettle(ctx context.Context, db DB, marketID uuid.UUID, version int64, after Cursor, size int) ([]PageBet, error) {
	rows, err := queries.ListBetsToSettle(ctx, db, settlementdb.ListBetsToSettleParams{
		MarketID:         marketID,
		Version:          version,
		AfterSelectionID: after.SelectionID,
		AfterBetID:       after.BetID,
		PageSize:         int32(size),
	})
	if err != nil {
		return nil, err
	}
	bets := make([]PageBet, len(rows))
	for i, row := range rows {
		bets[i] = PageBet{
			Bet:         settle.Bet{ID: row.BetID, BrandID: row.BrandID, PlayerID: row.PlayerID, Stake: row.Stake, Odds: row.Odds},
			SelectionID: row.SelectionID,
			Outcome:     settle.Outcome(row.Outcome),
		}
	}
	return bets, nil
}

// AdvanceJob moves the job's cursor to the last bet it has settled.
func AdvanceJob(ctx context.Context, db DB, marketID uuid.UUID, version int64, to Cursor) error {
	return queries.AdvanceJob(ctx, db, settlementdb.AdvanceJobParams{
		MarketID:         marketID,
		Version:          version,
		AfterSelectionID: uuid.NullUUID{UUID: to.SelectionID, Valid: true},
		AfterBetID:       uuid.NullUUID{UUID: to.BetID, Valid: true},
	})
}

// FinishJob sets the job's done_at.
func FinishJob(ctx context.Context, db DB, marketID uuid.UUID, version int64) error {
	return queries.FinishJob(ctx, db, settlementdb.FinishJobParams{MarketID: marketID, Version: version})
}
