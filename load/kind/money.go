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
	// BetsInterrupted are the bets k6 sent and saw no answer to because a
	// step or the run ended under them: each may be placed or not.
	BetsInterrupted int64 `json:"bets_interrupted"`
	// BetsLost are the bets k6 saw accepted that the database does not
	// have; BetsUnexpected the bets the database has beyond them and beyond
	// the interrupted ones.
	BetsLost       int64 `json:"bets_lost"`
	BetsUnexpected int64 `json:"bets_unexpected"`
	// BetsNotHeldOnce are the bets of the run without exactly one hold.
	BetsNotHeldOnce int64 `json:"bets_not_held_once"`
	// UnbalancedOperations are the operations of the ledger made during the
	// run whose entries do not sum to zero.
	UnbalancedOperations int64 `json:"unbalanced_operations"`
}

// betsInDatabase counts the bets of every run and player the database of
// the stand holds.
func betsInDatabase(ctx context.Context, dsn string) (int64, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("connect to PostgreSQL as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var n int64
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM bet.bets`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count the bets in the database: %w", err)
	}
	return n, nil
}

// betCounts are what k6 counted of the bets of a run: those it saw
// accepted, and those cut off in flight, which it never saw answered.
type betCounts struct {
	accepted, interrupted int64
}

// tally weighs the bets placed under the run's keys against what k6
// counted. A bet placed under the key of a failed request is told apart by
// its key and hides nothing. An interrupted bet has no key k6 printed: one
// that was placed is a bet beyond those accepted and is not unexpected, and
// while a run has interrupted bets the bets lost are the fewest that can be
// lost.
func (o *moneyOutcome) tally(k betCounts) {
	answered := o.BetsInDatabase - o.PlacedUnanswered
	o.BetsInterrupted = k.interrupted
	o.BetsLost = max(0, k.accepted-answered)
	o.BetsUnexpected = max(0, answered-k.accepted-k.interrupted)
}

// readMoney checks the money of a run whose bets carry keys starting with
// keyPrefix, against what k6 counted. unanswered are the keys of the bets
// whose request failed and which may be placed all the same.
func readMoney(ctx context.Context, dsn, keyPrefix string, w window, counted betCounts, unanswered []string) (moneyOutcome, error) {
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
	o.tally(counted)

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
