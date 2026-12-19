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
	// BetsInDatabase are the bets placed under the keys of the run; of
	// those, PlacedUnanswered are bets whose request k6 saw fail.
	BetsInDatabase   int64 `json:"bets_in_database"`
	PlacedUnanswered int64 `json:"placed_unanswered"`
	// BetsLost are the bets k6 saw accepted that the database does not
	// have; BetsUnexpected the bets the database has beyond them, as those
	// in flight when a run stopped at its first failure.
	BetsLost       int64 `json:"bets_lost"`
	BetsUnexpected int64 `json:"bets_unexpected"`
	// BetsNotHeldOnce are the bets of the run without exactly one hold.
	BetsNotHeldOnce int64 `json:"bets_not_held_once"`
	// UnbalancedOperations are the operations of the ledger made during the
	// run whose entries do not sum to zero.
	UnbalancedOperations int64 `json:"unbalanced_operations"`
}

// readMoney checks the money of a run whose bets carry keys starting with
// keyPrefix. k6 saw accepted bets; unanswered are the keys of the bets whose
// request failed and which may be placed all the same. A bet placed under
// an unanswered key is told apart by its key, so it cannot hide a lost one.
func readMoney(ctx context.Context, dsn, keyPrefix string, w window, accepted int64, unanswered []string) (moneyOutcome, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return moneyOutcome{}, fmt.Errorf("connect to PostgreSQL as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	var o moneyOutcome
	err = conn.QueryRow(ctx, `
		SELECT
			count(*),
			count(*) FILTER (WHERE idempotency_key = ANY($3::text[])),
			count(*) FILTER (WHERE (SELECT count(*) FROM wallet.ledger_tx t WHERE t.bet_id = b.id AND t.kind = 'hold') <> 1)
		FROM bet.bets b
		WHERE brand_id = $1 AND starts_with(idempotency_key, $2)`,
		brandID, keyPrefix, unanswered).Scan(&o.BetsInDatabase, &o.PlacedUnanswered, &o.BetsNotHeldOnce)
	if err != nil {
		return moneyOutcome{}, fmt.Errorf("count the bets of the run: %w", err)
	}
	answered := o.BetsInDatabase - o.PlacedUnanswered
	o.BetsLost = max(0, accepted-answered)
	o.BetsUnexpected = max(0, answered-accepted)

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
