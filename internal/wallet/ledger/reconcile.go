package ledger

import (
	"context"
	"fmt"

	"github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb"
)

// Violations is what one pass of Reconcile found: how many rows of the
// ledger break each of its invariants. In a correct ledger all three are
// zero.
type Violations struct {
	// Operations counts the operations whose entries do not sum to zero,
	// lie on accounts of more than one currency or of more than one brand,
	// or are a single entry; and the operations without entries, unless
	// the operation is a resettlement or a void: one that changed nothing
	// has none.
	Operations int64
	// Balances counts the accounts of players whose balance is not the sum
	// of their entries, and the house accounts whose balance is not zero: a
	// house account keeps no balance.
	Balances int64
	// Currencies counts the currencies whose entries do not sum to zero.
	Currencies int64
}

// Total is the number of violations of all three kinds: the value of the
// metric ledger_invariant_violations.
func (v Violations) Total() int64 {
	return v.Operations + v.Balances + v.Currencies
}

// Reconcile reads the whole ledger and counts what breaks its invariants. db
// is a pool or a connection; nothing is written and no row is locked.
//
// Each of the three queries is one statement and so sees the ledger at one
// moment: an operation is in it whole, with its entries and the balances it
// changed, or not at all. An operation committed between two of the queries
// is therefore not a violation to either.
//
// An error means the pass did not run to its end and found out nothing: it
// must not be read as "no violations".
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
