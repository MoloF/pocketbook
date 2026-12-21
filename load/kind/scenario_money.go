package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// outboxSchemas are the services whose outboxes a scenario waits to empty.
var outboxSchemas = []string{"wallet", "settlement", "player"}

// outboxDrained is how old the oldest waiting event of an outbox may be for
// it to count as empty under the background load: its relay publishes within
// a turn, so a younger one is the flow and not a backlog.
const outboxDrained = 5 * time.Second

// betChecks are what a scenario finds of its logical bets in the database.
type betChecks struct {
	// IdempotencyViolations are the logical bets with more than one bet in
	// the database; Lost the accepted ones with none; PlacedOn503 those
	// whose every attempt got 503 and that were placed all the same.
	IdempotencyViolations int64 `json:"idempotency_violations"`
	Lost                  int64 `json:"lost"`
	PlacedOn503           int64 `json:"placed_on_503"`
}

// checkBets weighs every logical bet against the bets the database holds
// under its keys: one logical bet is at most one bet, an accepted one is
// exactly one, and one the stand only refused with 503 is none.
func checkBets(bets []logicalBet, inDatabase map[string]int) betChecks {
	var c betChecks
	for _, bet := range bets {
		placed := 0
		for _, key := range bet.keys() {
			placed += inDatabase[key]
		}
		switch {
		case placed > 1:
			c.IdempotencyViolations++
		case placed == 0 && bet.answer() == "accepted":
			c.Lost++
		}
		if placed > 0 && bet.onlyRefusedFor("status_503") {
			c.PlacedOn503++
		}
	}
	return c
}

// betsByKey counts the bets of the run by their keys.
func betsByKey(ctx context.Context, conn *pgx.Conn, keyPrefix string) (map[string]int, error) {
	rows, err := conn.Query(ctx, `
		SELECT idempotency_key, count(*) FROM bet.bets
		WHERE brand_id = $1 AND starts_with(idempotency_key, $2)
		GROUP BY idempotency_key`, brandID, keyPrefix)
	if err != nil {
		return nil, fmt.Errorf("read the bets of the run by key: %w", err)
	}
	counts := map[string]int{}
	for rows.Next() {
		var key string
		var n int
		if err := rows.Scan(&key, &n); err != nil {
			return nil, err
		}
		counts[key] = n
	}
	return counts, rows.Err()
}

// notProjected counts the bets of the run that settlement-service has not
// taken into its projection.
func notProjected(ctx context.Context, conn *pgx.Conn, keyPrefix string) (int64, error) {
	var n int64
	err := conn.QueryRow(ctx, `
		SELECT count(*) FROM bet.bets b
		WHERE b.brand_id = $1 AND starts_with(b.idempotency_key, $2)
		  AND NOT EXISTS (SELECT 1 FROM settlement.bets s WHERE s.bet_id = b.id)`, brandID, keyPrefix).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count the bets settlement-service has not projected: %w", err)
	}
	return n, nil
}

// outboxBacklog is the age in seconds of the oldest event waiting in each
// outbox, 0 for one with none waiting.
func outboxBacklog(ctx context.Context, conn *pgx.Conn) (map[string]float64, error) {
	ages := map[string]float64{}
	for _, schema := range outboxSchemas {
		var age float64
		err := conn.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 FROM `+schema+
			`.outbox_events WHERE status = 'pending'`).Scan(&age)
		if err != nil {
			return nil, fmt.Errorf("read the outbox of %s: %w", schema, err)
		}
		ages[schema] = age
	}
	return ages, nil
}

// backlogged names the outboxes whose oldest waiting event is older than
// outboxDrained.
func backlogged(ages map[string]float64) []string {
	var names []string
	for _, schema := range outboxSchemas {
		if ages[schema] > outboxDrained.Seconds() {
			names = append(names, fmt.Sprintf("%s %.0f s", schema, ages[schema]))
		}
	}
	return names
}

// waitDrained waits until every outbox is empty, polling every second, and
// returns how long after since it was; past limit it returns the limit and
// the outboxes still waiting.
func waitDrained(ctx context.Context, conn *pgx.Conn, since time.Time, limit time.Duration) (time.Duration, []string, error) {
	for {
		ages, err := outboxBacklog(ctx, conn)
		if err != nil {
			return 0, nil, err
		}
		waiting := backlogged(ages)
		if len(waiting) == 0 {
			return time.Since(since), nil, nil
		}
		if time.Since(since) >= limit {
			return limit, waiting, nil
		}
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// waitProjected waits until settlement-service has projected every bet of
// the run, or until limit, and returns the bets it has not.
func waitProjected(ctx context.Context, conn *pgx.Conn, keyPrefix string, limit time.Duration) (int64, error) {
	deadline := time.Now().Add(limit)
	for {
		n, err := notProjected(ctx, conn, keyPrefix)
		if err != nil || n == 0 || time.Now().After(deadline) {
			return n, err
		}
		select {
		case <-ctx.Done():
			return n, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// betsSoFar counts the bets of the run placed so far: the background is
// betting once they grow.
func betsSoFar(ctx context.Context, conn *pgx.Conn, keyPrefix string) (int64, error) {
	var n int64
	err := conn.QueryRow(ctx, `SELECT count(*) FROM bet.bets WHERE brand_id = $1 AND starts_with(idempotency_key, $2)`, brandID, keyPrefix).Scan(&n)
	return n, err
}
