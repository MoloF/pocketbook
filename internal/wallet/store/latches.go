package store

import (
	"context"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/store/betdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Each statement below sets a latch, or changes the result behind one, and
// returns the bet's next version. Its condition repeats the check the
// caller made under the bet's lock, as a second line: no row back is an
// error, pgx.ErrNoRows, not an answer.

// SettleBet sets settled_at with the first result the bet is settled by.
func SettleBet(ctx context.Context, db DB, betID ids.BetID, outcome betting.Outcome, resultVersion int64, payout money.Amount) (version int64, err error) {
	row, err := queries.SettleBet(ctx, db, betdb.SettleBetParams{
		ID:            betID.UUID,
		Status:        string(betting.StatusSettled),
		Outcome:       string(outcome),
		ResultVersion: resultVersion,
		Payout:        payout,
	})
	return row.Version, err
}

// ResettleBet applies a newer result to a settled bet; the latch stays.
func ResettleBet(ctx context.Context, db DB, betID ids.BetID, outcome betting.Outcome, resultVersion int64, payout money.Amount) (version int64, err error) {
	return queries.ResettleBet(ctx, db, betdb.ResettleBetParams{
		ID:            betID.UUID,
		Outcome:       string(outcome),
		ResultVersion: resultVersion,
		Payout:        payout,
	})
}

// VoidBet sets voided_at.
func VoidBet(ctx context.Context, db DB, betID ids.BetID) (version int64, voidedAt *time.Time, err error) {
	row, err := queries.VoidBet(ctx, db, betdb.VoidBetParams{ID: betID.UUID, Status: string(betting.StatusVoided)})
	return row.Version, row.VoidedAt, err
}

// ManualSettlement is what SettleBetManually set: the bet's next version and
// its two latches, settled_at kept when it was set before.
type ManualSettlement struct {
	Version   int64
	SettledAt *time.Time
	ManualAt  *time.Time
}

// SettleBetManually sets manual_settlement_at, and settled_at when the bet
// had no settlement, with the outcome and payout of the hand.
func SettleBetManually(ctx context.Context, db DB, betID ids.BetID, outcome betting.Outcome, payout money.Amount) (ManualSettlement, error) {
	row, err := queries.SettleBetManually(ctx, db, betdb.SettleBetManuallyParams{
		ID: betID.UUID, Status: string(betting.StatusSettled), Outcome: string(outcome), Payout: payout,
	})
	return ManualSettlement{Version: row.Version, SettledAt: row.SettledAt, ManualAt: row.ManualSettlementAt}, err
}
