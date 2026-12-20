package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/store/betdb"
)

// Reconciliation is what a check of the ledger found: the counts of the
// invariants it found broken, and when it ended, by the clock of the
// database.
type Reconciliation struct {
	Operations int64
	Balances   int64
	Currencies int64
	CheckedAt  time.Time
}

// ClaimReconciliation claims the check of the ledger for the caller when the
// last one, by any replica, began dueAfter ago or more, and returns the
// claim, under which the check records what it finds. False: it is not due.
func ClaimReconciliation(ctx context.Context, db DB, dueAfter time.Duration) (claim time.Time, claimed bool, err error) {
	claim, err = queries.ClaimReconciliation(ctx, db, dueAfter.Milliseconds())
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	return claim, err == nil, err
}

// RecordReconciliation writes the counts of found as those of the last check
// under its claim and returns them with the time the database wrote them.
// False: another replica has claimed the check since, and its check is the
// one that counts.
func RecordReconciliation(ctx context.Context, db DB, claim time.Time, found Reconciliation) (Reconciliation, bool, error) {
	checkedAt, err := queries.RecordReconciliation(ctx, db, betdb.RecordReconciliationParams{
		Operations: found.Operations, Balances: found.Balances, Currencies: found.Currencies, Claim: claim,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Reconciliation{}, false, nil
	}
	if err != nil {
		return Reconciliation{}, false, err
	}
	found.CheckedAt = *checkedAt
	return found, true, nil
}

// LastReconciliation is what the last check found that ran to its end, by
// any replica; false before the first.
func LastReconciliation(ctx context.Context, db DB) (Reconciliation, bool, error) {
	row, err := queries.LastReconciliation(ctx, db)
	if err != nil || row.CheckedAt == nil {
		return Reconciliation{}, false, err
	}
	return Reconciliation{Operations: row.Operations, Balances: row.Balances, Currencies: row.Currencies, CheckedAt: *row.CheckedAt}, true, nil
}
