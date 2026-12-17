package ledger

import (
	"context"
	"fmt"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
)

// Violations counts the rows one Reconcile pass found breaking each
// invariant; a correct ledger has zero of each.
type Violations struct {
	// Operations counts operations whose entries do not sum to zero, span
	// several currencies or brands, or are a single entry, and those without
	// entries unless a resettlement or void that changed nothing.
	Operations int64
	// Balances counts player accounts whose balance is not their entries'
	// sum, and house accounts with a balance: they keep none.
	Balances int64
	// Currencies counts currencies whose entries do not sum to zero.
	Currencies int64
}

// Total is the violations of all three kinds, the value of
// ledger_invariant_violations.
func (v Violations) Total() int64 {
	return v.Operations + v.Balances + v.Currencies
}

// Reconcile reads the whole ledger and counts what breaks its invariants,
// writing and locking nothing. db is a pool or a connection.
//
// Each query is one statement and sees the ledger at one moment, an
// operation whole or not at all, so one committed between two queries is a
// violation to neither.
//
// An error means the pass found out nothing; it is never "no violations".
func Reconcile(ctx context.Context, db ledgerdb.DBTX) (Violations, error) {
	queries := ledgerdb.New()

	operations, err := queries.CountBrokenOperations(ctx, db, []string{string(kindResettlement), string(kindVoid)})
	if err != nil {
		return Violations{}, fmt.Errorf("ledger: reconcile: check the entries of the operations: %w", err)
	}
	balances, err := queries.CountBrokenBalances(ctx, db, houseOwnerID)
	if err != nil {
		return Violations{}, fmt.Errorf("ledger: reconcile: check the balances of the accounts: %w", err)
	}
	currencies, err := queries.CountUnbalancedCurrencies(ctx, db)
	if err != nil {
		return Violations{}, fmt.Errorf("ledger: reconcile: sum the entries of every currency: %w", err)
	}
	return Violations{Operations: operations, Balances: balances, Currencies: currencies}, nil
}
