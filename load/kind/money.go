package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// moneyOutcome is what the database of the stand holds of a run's money,
// read by the account of the stand, which reads every schema and writes
// none.
type moneyOutcome struct {
	// BetsInDatabase are the bets of the brand of the run accepted during
	// it; BetsLost those k6 saw accepted beyond them.
	BetsInDatabase int64 `json:"bets_in_database"`
	BetsLost       int64 `json:"bets_lost"`
	// UnbalancedOperations are the operations of the ledger made during the
	// run whose entries do not sum to zero.
	UnbalancedOperations int64 `json:"unbalanced_operations"`
}

// readMoney checks the money of the run's window: the bets k6 saw accepted
// are in the database, and every operation of the ledger since the run
// started sums to zero.
func readMoney(ctx context.Context, dsn string, w window, accepted int64) (moneyOutcome, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return moneyOutcome{}, fmt.Errorf("connect to PostgreSQL as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	// The players of a run are its own, signed up when it started, so the
	// brand's bets since then are the run's.
	var o moneyOutcome
	err = conn.QueryRow(ctx, `SELECT count(*) FROM bet.bets WHERE brand_id = $1 AND accepted_at >= $2`,
		brandID, w.runStart).Scan(&o.BetsInDatabase)
	if err != nil {
		return moneyOutcome{}, fmt.Errorf("count the bets of the run: %w", err)
	}
	o.BetsLost = max(0, accepted-o.BetsInDatabase)

	err = conn.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT e.tx_id
			FROM wallet.ledger_entries e
			JOIN wallet.ledger_tx t ON t.id = e.tx_id
			WHERE t.created_at >= $1
			GROUP BY e.tx_id
			HAVING sum(e.amount) <> 0
		) unbalanced`, w.runStart.Add(-time.Minute)).Scan(&o.UnbalancedOperations)
	if err != nil {
		return moneyOutcome{}, fmt.Errorf("sum the entries of the operations of the run: %w", err)
	}
	return o, nil
}
