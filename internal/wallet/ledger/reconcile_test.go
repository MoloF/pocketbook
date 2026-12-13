package ledger

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// reconcileFindsNothing fails the test unless a pass of Reconcile over the
// ledger finds no violation. Every test that calls wantInvariants calls it:
// whatever the operations of the ledger leave behind, the reconciliation of
// the service must not raise an alert over it.
func reconcileFindsNothing(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	found, err := Reconcile(ctx, pool)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if found != (Violations{}) {
		t.Errorf("Reconcile found %+v in a ledger only its own operations wrote, want none", found)
	}
}

// A ledger that was written past its code, straight into the tables, is
// what the reconciliation exists for. Each row breaks a healthy ledger in
// one way and tells what a pass must count. The role of the service owns
// the tables, so the database lets every one of these statements through.
func TestReconcileCountsWhatWasWrittenPastTheLedger(t *testing.T) {
	tests := []struct {
		name string
		// statements break the ledger. @forged is the id of a new
		// operation, @player the player, @other a player of another brand
		// with 100 EUR in cash.
		statements []string
		want       Violations
	}{
		{
			name: "nothing: the operations of the ledger alone",
			want: Violations{},
		},
		{
			name: "a balance that is not the sum of the entries",
			statements: []string{
				`UPDATE wallet.accounts SET balance = balance + 1
				 WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
			},
			want: Violations{Balances: 1},
		},
		{
			name: "a house account that keeps a balance",
			statements: []string{
				`UPDATE wallet.accounts SET balance = 5
				 WHERE kind = 'house_deposits' AND currency = 'EUR'
				   AND brand_id = (SELECT brand_id FROM wallet.accounts WHERE owner_id = @player LIMIT 1)`,
			},
			want: Violations{Balances: 1},
		},
		{
			// The entry no longer matches the other entry of its operation,
			// the balance of its account, or the rest of its currency.
			name: "an entry with another amount",
			statements: []string{
				`UPDATE wallet.ledger_entries SET amount = amount + 1
				 WHERE id = (
				   SELECT min(e.id) FROM wallet.ledger_entries AS e
				   JOIN wallet.accounts AS a ON a.id = e.account_id
				   WHERE a.owner_id = @player AND a.kind = 'cash' AND a.currency = 'EUR')`,
			},
			want: Violations{Operations: 1, Balances: 1, Currencies: 1},
		},
		{
			name: "an entry that was removed",
			statements: []string{
				`DELETE FROM wallet.ledger_entries
				 WHERE id = (
				   SELECT min(e.id) FROM wallet.ledger_entries AS e
				   JOIN wallet.accounts AS a ON a.id = e.account_id
				   WHERE a.owner_id = @player AND a.kind = 'cash' AND a.currency = 'EUR')`,
			},
			want: Violations{Operations: 1, Balances: 1, Currencies: 1},
		},
		{
			// Its entries sum to zero and the balances follow them: only
			// the currencies give it away (DEC-100079).
			name: "an operation that takes EUR and gives USD",
			statements: []string{
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'deposit')`,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
				 FROM wallet.accounts WHERE owner_id = @player AND kind = 'cash'`,
				`UPDATE wallet.accounts
				 SET balance = balance + CASE currency WHEN 'EUR' THEN -10 ELSE 10 END
				 WHERE owner_id = @player AND kind = 'cash'`,
			},
			want: Violations{Operations: 1, Currencies: 2},
		},
		{
			// One currency, a sum of zero, balances that follow: only the
			// brands give it away. Money does not pass from one brand to
			// another (DEC-100085).
			name: "an operation that takes EUR in one brand and gives EUR in another",
			statements: []string{
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'deposit')`,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, CASE owner_id WHEN @player THEN -10 ELSE 10 END
				 FROM wallet.accounts WHERE owner_id IN (@player, @other) AND kind = 'cash' AND currency = 'EUR'`,
				`UPDATE wallet.accounts
				 SET balance = balance + CASE owner_id WHEN @player THEN -10 ELSE 10 END
				 WHERE owner_id IN (@player, @other) AND kind = 'cash' AND currency = 'EUR'`,
			},
			want: Violations{Operations: 1},
		},
		{
			name: "a deposit without entries",
			statements: []string{
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'deposit')`,
			},
			want: Violations{Operations: 1},
		},
		{
			// The one kind that may have none (DEC-100069).
			name: "a resettlement without entries",
			statements: []string{
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'resettlement')`,
			},
			want: Violations{},
		},
		{
			// Sums to zero, changes no balance, and still is not a
			// transfer: money passes between two accounts.
			name: "an operation of a single entry of zero",
			statements: []string{
				`INSERT INTO wallet.ledger_tx (id, idempotency_key, kind) VALUES (@forged, 'forged', 'deposit')`,
				`INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
				 SELECT @forged, id, 0 FROM wallet.accounts WHERE owner_id = @player AND kind = 'cash' AND currency = 'EUR'`,
			},
			want: Violations{Operations: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// All six operations, in two currencies, the resettlement that
			// moves nothing among them.
			eur := newPlayer(t, 2)
			usd := eur.in("USD")
			lost, won := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
			eur.do(eur.deposit("100", "top-up in EUR"))
			usd.do(usd.deposit("100", "top-up in USD"))
			eur.do(eur.hold(lost, "10"))
			eur.do(eur.lose(lost, 1, "10"))
			usd.do(usd.hold(won, "10"))
			usd.do(usd.win(won, 1, "10", "25"))
			usd.do(usd.resettle(won, 2, "25"))
			released := uuid.Must(uuid.NewV7())
			eur.do(eur.hold(released, "5"))
			eur.do(eur.release(released, "5"))
			// A second brand with a player of its own: every operation of
			// the ledger stays inside one brand, its house accounts included.
			other := eur.another()
			other.brandID = uuid.Must(uuid.NewV7())
			other.do(other.deposit("100", "top-up in another brand"))
			eur.wantInvariants()

			args := pgx.NamedArgs{"forged": uuid.Must(uuid.NewV7()), "player": eur.playerID, "other": other.playerID}
			for _, statement := range tt.statements {
				if _, err := eur.pool.Exec(eur.ctx, statement, args); err != nil {
					t.Fatalf("the database refused %s: %v", statement, err)
				}
			}

			got, err := Reconcile(eur.ctx, eur.pool)
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if got != tt.want {
				t.Errorf("Reconcile = %+v, want %+v", got, tt.want)
			}
			if got.Total() != tt.want.Operations+tt.want.Balances+tt.want.Currencies {
				t.Errorf("Total = %d, want the sum of %+v", got.Total(), tt.want)
			}
			// The invariants as the tests of the ledger state them agree
			// on whether the ledger is broken.
			if broken := checkInvariants(eur.ctx, eur.pool) != nil; broken != (tt.want.Total() > 0) {
				t.Errorf("checkInvariants says the ledger is broken: %v, Reconcile counted %d violations", broken, got.Total())
			}
		})
	}
}

// An operation that commits while a pass runs is not a violation: every
// query of the pass sees an operation whole or not at all. Players deposit,
// hold and settle at once here, and each pass made meanwhile must find
// nothing.
func TestReconcileFindsNothingWhileOperationsRun(t *testing.T) {
	const (
		players          = 8
		betsOfEachPlayer = 40
	)
	first := newPlayer(t, players+1)

	var working sync.WaitGroup
	for i := range players {
		p := first.another().in(sequenceCurrencies[i%len(sequenceCurrencies)])
		working.Add(1)
		go func() {
			defer working.Done()
			for range betsOfEachPlayer {
				betID := uuid.Must(uuid.NewV7())
				calls := []call{p.deposit("10", uuid.Must(uuid.NewV7()).String()), p.hold(betID, "10"), p.win(betID, 1, "10", "15"), p.resettle(betID, 2, "5")}
				for _, c := range calls {
					if _, err := commit(p.ctx, p.pool, c); err != nil {
						t.Errorf("an operation failed: %v", err)
						return
					}
				}
			}
		}()
	}
	finished := make(chan struct{})
	go func() {
		working.Wait()
		close(finished)
	}()

	passes := 0
	for running := true; running; {
		select {
		case <-finished:
			running = false
		default:
		}
		found, err := Reconcile(first.ctx, first.pool)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if found != (Violations{}) {
			t.Fatalf("pass %d found %+v while operations were committing, want none", passes+1, found)
		}
		passes++
	}
	t.Logf("%d passes while %d operations ran", passes, players*betsOfEachPlayer*4)
	first.wantInvariants()
}
