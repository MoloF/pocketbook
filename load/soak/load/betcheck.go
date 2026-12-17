package load

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// checkTimeout is the time the check of the database has at the end of a
// run.
const checkTimeout = time.Minute

// checkBets reads the run's bets from the database, through the PgBouncer
// alias kept for the harness, and compares them with the bets the run got
// accepted: every accepted bet has one row, one hold and its idempotency
// key, and no bet is there that the run did not get. It returns the
// violations found, one a bet, and the first of them in words.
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
