package betting

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

// The database refuses every wrong row of the schema bet itself, whatever
// code inserts it (RULE-CONSTRAINTS-BEFORE-LOCKS). Each row breaks one rule
// next to a right row the test inserts first. The rows of the keys of the
// API are refused by the table of pkg/idem: the set idemtest proves that on
// the schema of the service, in internal/wallet/app.
func TestTheDatabaseRefusesAWrongRow(t *testing.T) {
	f := newFixture(t)
	bet, player := uuid.New(), uuid.New()
	right := []string{
		`INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
		 VALUES ('` + bet.String() + `', '` + f.brand.String() + `', '` + player.String() + `', 'k', 'USD', 10, 'accepted', now())`,
		`INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + bet.String() + `', gen_random_uuid(), 1.85, 1)`,
		`INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day, staked)
		 VALUES ('` + f.brand.String() + `', '` + player.String() + `', 'USD', current_date, 10)`,
	}
	for _, statement := range right {
		if _, err := f.pool.Exec(f.ctx, statement); err != nil {
			t.Fatalf("a right row: %v", err)
		}
	}

	const (
		unique = "23505"
		check  = "23514"
		zero   = "00000000-0000-0000-0000-000000000000"
	)
	newBet := func(key, stake, status, settledAt, voidedAt string) string {
		return `INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at, settled_at, voided_at)
		 VALUES (gen_random_uuid(), '` + f.brand.String() + `', '` + player.String() + `', '` + key + `', 'USD', ` + stake + `, '` + status + `', now(), ` + settledAt + `, ` + voidedAt + `)`
	}
	tests := []struct {
		name      string
		statement string
		code      string
	}{
		{"a second bet with the key", newBet("k", "10", "accepted", "NULL", "NULL"), unique},
		{"a latch before the acceptance", newBet("k2", "10", "settled", "now() - interval '1 second'", "NULL"), check},
		{"a void before the acceptance", newBet("k3", "10", "voided", "NULL", "now() - interval '1 second'"), check},
		{"a status the latches do not give", newBet("k4", "10", "settled", "NULL", "NULL"), check},
		{"a settled bet whose status stays accepted", newBet("k5", "10", "accepted", "now()", "NULL"), check},
		{"a voided bet whose status is settled", newBet("k6", "10", "settled", "now()", "now()"), check},
		{"a status no latch has", newBet("k7", "10", "pending", "NULL", "NULL"), check},
		{"a stake of zero", newBet("k8", "0", "accepted", "NULL", "NULL"), check},
		{"a negative stake", newBet("k9", "-1", "accepted", "NULL", "NULL"), check},
		{"an empty key", newBet("", "10", "accepted", "NULL", "NULL"), check},
		{"a second selection of a bet", `INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + bet.String() + `', gen_random_uuid(), 2, 1)`, unique},
		{"odds of one", `INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + uuid.NewString() + `', gen_random_uuid(), 1, 1)`, check},
		{"odds version zero", `INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + uuid.NewString() + `', gen_random_uuid(), 2, 0)`, check},
		{"a selection of no bet", `INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + uuid.NewString() + `', gen_random_uuid(), 2, 1)`, "23503"},
		{"a projection of version zero", `INSERT INTO bet.player_projection (player_id, brand_id, status, version)
		 VALUES (gen_random_uuid(), gen_random_uuid(), 'active', 0)`, check},
		{"a negative daily limit", `INSERT INTO bet.player_projection (player_id, brand_id, status, daily_stake, version)
		 VALUES (gen_random_uuid(), gen_random_uuid(), 'active', -1, 1)`, check},
		{"a second row of a day", `INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day, staked)
		 VALUES ('` + f.brand.String() + `', '` + player.String() + `', 'USD', current_date, 5)`, unique},
		{"a day staked below zero", `UPDATE bet.player_daily_stakes SET staked = staked - 11 WHERE player_id = '` + player.String() + `'`, check},
		{"a bet in no currency", `INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
		 VALUES (gen_random_uuid(), '` + f.brand.String() + `', '` + player.String() + `', 'k10', '', 10, 'accepted', now())`, check},
		{"a bet of the zero brand", `INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
		 VALUES (gen_random_uuid(), '` + zero + `', '` + player.String() + `', 'k11', 'USD', 10, 'accepted', now())`, check},
		{"a bet of the zero player", `INSERT INTO bet.bets (id, brand_id, player_id, idempotency_key, currency, stake, status, accepted_at)
		 VALUES (gen_random_uuid(), '` + f.brand.String() + `', '` + zero + `', 'k12', 'USD', 10, 'accepted', now())`, check},
		{"a bet on the zero selection", `INSERT INTO bet.bet_selections (bet_id, selection_id, odds, odds_version)
		 VALUES ('` + uuid.NewString() + `', '` + zero + `', 2, 1)`, check},
		{"a day in no currency", `INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day, staked)
		 VALUES ('` + f.brand.String() + `', '` + player.String() + `', '', current_date, 1)`, check},
		{"a day of the zero player", `INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day, staked)
		 VALUES ('` + f.brand.String() + `', '` + zero + `', 'USD', current_date, 1)`, check},
		{"a day of the zero brand", `INSERT INTO bet.player_daily_stakes (brand_id, player_id, currency, day, staked)
		 VALUES ('` + zero + `', '` + player.String() + `', 'USD', current_date, 1)`, check},
		{"a projection in an empty currency", `INSERT INTO bet.player_projection (player_id, brand_id, status, currency, version)
		 VALUES (gen_random_uuid(), gen_random_uuid(), 'active', '', 1)`, check},
		{"a projection without a status", `INSERT INTO bet.player_projection (player_id, brand_id, status, version)
		 VALUES (gen_random_uuid(), gen_random_uuid(), '', 1)`, check},
		{"a projection of the zero player", `INSERT INTO bet.player_projection (player_id, brand_id, status, version)
		 VALUES ('` + zero + `', gen_random_uuid(), 'active', 1)`, check},
		{"a projection of the zero brand", `INSERT INTO bet.player_projection (player_id, brand_id, status, version)
		 VALUES (gen_random_uuid(), '` + zero + `', 'active', 1)`, check},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.pool.Exec(f.ctx, tt.statement)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != tt.code {
				t.Errorf("the statement = %v, want the database to refuse it with %s", err, tt.code)
			}
		})
	}
}
