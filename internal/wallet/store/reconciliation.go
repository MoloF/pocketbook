package store

import (
	"context"
	"time"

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
// last one, by any replica, began dueAfter ago or more. False: it is not due.
func ClaimReconciliation(ctx context.Context, db DB, dueAfter time.Duration) (bool, error) {
	claimed, err := queries.ClaimReconciliation(ctx, db, dueAfter.Milliseconds())
	return claimed == 1, err
}

// RecordReconciliation writes the counts of found as those of the last check
// and returns them with the time the database wrote them.
func RecordReconciliation(ctx context.Context, db DB, found Reconciliation) (Reconciliation, error) {
	checkedAt, err := queries.RecordReconciliation(ctx, db, betdb.RecordReconciliationParams{
		Operations: found.Operations, Balances: found.Balances, Currencies: found.Currencies,
	})
	if err != nil {
		return Reconciliation{}, err
	}
	found.CheckedAt = *checkedAt
	return found, nil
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
