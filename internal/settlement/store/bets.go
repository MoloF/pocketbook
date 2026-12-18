package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store/settlementdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// InsertBet keeps an accepted bet; a repeat inserts nothing.
func InsertBet(ctx context.Context, db DB, in settle.Accepted) error {
	return queries.InsertBet(ctx, db, settlementdb.InsertBetParams{
		BetID:       in.Bet.ID.UUID,
		BrandID:     in.Bet.BrandID.UUID,
		PlayerID:    in.Bet.PlayerID.UUID,
		SelectionID: in.SelectionID.UUID,
		Currency:    in.Bet.Stake.Currency(),
		Stake:       in.Bet.Stake.Amount(),
		Odds:        in.Bet.Odds,
		AcceptedAt:  in.AcceptedAt,
	})
}

// OpenSelection makes the selection's row without a result when there is
// none.
func OpenSelection(ctx context.Context, db DB, selectionID ids.SelectionID) error {
	return queries.OpenSelection(ctx, db, selectionID.UUID)
}

// ShareSelection reads the result on the selection's row under a shared
// lock. Version 0 is no result yet.
func ShareSelection(ctx context.Context, db DB, selectionID ids.SelectionID) (version int64, outcome settle.Outcome, err error) {
	row, err := queries.ShareSelection(ctx, db, selectionID.UUID)
	return row.ResultVersion, settle.Outcome(row.Outcome), err
}

// VoidBet sets the bet's voided_at; a bet the projection does not have, or
// one voided already, is left as it is.
func VoidBet(ctx context.Context, db DB, v settle.Voided) error {
	_, err := queries.VoidBet(ctx, db, settlementdb.VoidBetParams{BetID: v.BetID.UUID, VoidedAt: v.VoidedAt})
	return err
}

// InsertSettlement keeps the bet's settlement by a version of its result.
// inserted is false when the bet is settled by this version already: then
// nothing is written.
func InsertSettlement(
	ctx context.Context, db DB, betID ids.BetID, version int64, outcome settle.Outcome, payout money.Amount,
) (settledAt time.Time, inserted bool, err error) {
	settledAt, err = queries.InsertSettlement(ctx, db, settlementdb.InsertSettlementParams{
		BetID:         betID.UUID,
		ResultVersion: version,
		Outcome:       string(outcome),
		Payout:        payout,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return settledAt, true, nil
}
