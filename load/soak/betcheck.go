package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// checkTimeout is the time the check of the database has at the end of a
// run.
const checkTimeout = time.Minute

// checkBets reads the bets of the brand of the run from the database,
// through the alias of PgBouncer kept for the harness, and compares them
// with the bets the run got accepted: every accepted bet has one row, one
// hold and its idempotency key, and there is no bet the run did not get. It
// returns the violations found, one a bet, and the first of them told in
// words.
func checkBets(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID, accepted map[string]time.Time) (violations int, first string, err error) {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `
		SELECT b.id::text,
		       (SELECT count(*) FROM wallet.ledger_tx AS t WHERE t.bet_id = b.id AND t.kind = 'hold') AS holds,
		       EXISTS (
		         SELECT 1 FROM wallet.idempotency_keys AS k
		         WHERE k.scope = b.brand_id::text || ':' || b.player_id::text AND k.key = b.idempotency_key
		       ) AS keyed
		FROM bet.bets AS b
		WHERE b.brand_id = $1`, brand)
	if err != nil {
		return 0, "", fmt.Errorf("read the bets of the run: %w", err)
	}
	defer rows.Close()
	violation := func(format string, args ...any) {
		violations++
		if first == "" {
			first = fmt.Sprintf(format, args...)
		}
	}
	found := map[string]bool{}
	for rows.Next() {
		var id string
		var holds int
		var keyed bool
		if err := rows.Scan(&id, &holds, &keyed); err != nil {
			return 0, "", err
		}
		found[id] = true
		switch {
		case !isAccepted(accepted, id):
			violation("the bet %s is in the database and the run never got it accepted", id)
		case holds != 1:
			violation("the bet %s has %d holds, want 1", id, holds)
		case !keyed:
			violation("the bet %s has no idempotency key", id)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, "", fmt.Errorf("read the bets of the run: %w", err)
	}
	for id := range accepted {
		if !found[id] {
			violation("the bet %s was accepted and is not in the database", id)
		}
	}
	return violations, first, nil
}

func isAccepted(accepted map[string]time.Time, id string) bool {
	_, ok := accepted[id]
	return ok
}

// waitForPlayers waits until the projection of the service has every
// player of the run, for 30 seconds at most.
func waitForPlayers(ctx context.Context, pool *pgxpool.Pool, brand uuid.UUID, want int) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		var have int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM bet.player_projection WHERE brand_id = $1`, brand).Scan(&have)
		if err == nil && have >= want {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("the projection of the service has %d of the %d players of the run after 30 s", have, want)
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("read the projection of the players: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
