package inbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/inbox"
)

// waitTimeout is how long a test waits for one thing to happen.
const waitTimeout = 45 * time.Second

// RM-0004 AC-03 at the moment the contract set leaves out: the copy of an event
// arrives while its first delivery is still inside its transaction. That is
// what a rebalance makes of a handler that is slow to return: the next
// reader of the partition gets the same message while the first handler has
// not ended yet.
//
// Record of the copy waits for that transaction and then follows it. If the
// first delivery commits, the copy is dropped. If its handler fails and
// rolls back, the copy is the event and is processed: dropped then, the
// event would be lost, with nothing in the inbox to tell.
func TestCopyWaitsForTheDeliveryInFlight(t *testing.T) {
	tests := []struct {
		name string
		// commit: the first delivery commits. False: its handler fails and
		// the transaction is rolled back.
		commit bool
		// wantNew is what Record tells the copy.
		wantNew        bool
		wantDuplicates float64
	}{
		{name: "the first delivery commits: the copy is dropped", commit: true, wantNew: false, wantDuplicates: 1},
		{name: "the first delivery rolls back: the copy is processed", commit: false, wantNew: true, wantDuplicates: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool := newPool(t)
			// What the handlers change: how many times an event was applied.
			if _, err := pool.Exec(ctx, `
				CREATE TABLE handler_state (applied int NOT NULL);
				INSERT INTO handler_state (applied) VALUES (0)`); err != nil {
				t.Fatal(err)
			}
			in, err := inbox.New("settlement")
			if err != nil {
				t.Fatal(err)
			}
			eventID := uuid.Must(uuid.NewV7())

			// The first delivery: the event recorded, its change made, the
			// transaction still open.
			first, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = first.Rollback(ctx) }()
			if isNew, err := in.Record(ctx, first, eventID); err != nil || !isNew {
				t.Fatalf("Record of the first delivery = %v, %v; want true, nil", isNew, err)
			}
			if _, err := first.Exec(ctx, `UPDATE handler_state SET applied = applied + 1`); err != nil {
				t.Fatal(err)
			}

			// The copy, in a transaction of its own, written as a handler is:
			// the mark first, then the change.
			type outcome struct {
				isNew bool
				err   error
			}
			copied := make(chan outcome, 1)
			go func() {
				copied <- func() outcome {
					second, err := pool.Begin(ctx)
					if err != nil {
						return outcome{err: err}
					}
					defer func() { _ = second.Rollback(ctx) }()
					isNew, err := in.Record(ctx, second, eventID)
					if err != nil || !isNew {
						return outcome{isNew: isNew, err: err}
					}
					if _, err := second.Exec(ctx, `UPDATE handler_state SET applied = applied + 1`); err != nil {
						return outcome{isNew: true, err: err}
					}
					return outcome{isNew: true, err: second.Commit(ctx)}
				}()
			}()

			// The database says when the copy waits for the first delivery.
			waitForLockWaiter(ctx, t, pool)
			select {
			case got := <-copied:
				t.Fatalf("Record of the copy returned (%v, %v) while the first delivery was still in its transaction", got.isNew, got.err)
			default:
			}

			if tt.commit {
				err = first.Commit(ctx)
			} else {
				err = first.Rollback(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}

			var got outcome
			select {
			case got = <-copied:
			case <-time.After(waitTimeout):
				t.Fatalf("waited %s for the copy to end after the first delivery had", waitTimeout)
			}
			if got.err != nil || got.isNew != tt.wantNew {
				t.Errorf("the copy: new = %v, error %v; want %v, nil", got.isNew, got.err, tt.wantNew)
			}

			// Whichever of the two went through, the event was applied once
			// and is recorded once.
			var applied, marks int
			if err := pool.QueryRow(ctx, `SELECT (SELECT applied FROM handler_state), (SELECT count(*) FROM inbox)`).Scan(&applied, &marks); err != nil {
				t.Fatal(err)
			}
			if applied != 1 || marks != 1 {
				t.Errorf("the event was applied %d times and is recorded %d times, want 1 and 1", applied, marks)
			}
			if got := duplicates(t, in); got != tt.wantDuplicates {
				t.Errorf("inbox_duplicates_total = %v, want %v", got, tt.wantDuplicates)
			}
		})
	}
}

// waitForLockWaiter returns once a session of the database of the test
// waits for a lock. The database is the only one that knows; it is asked
// often, until waitTimeout.
func waitForLockWaiter(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		var waiting int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`,
		).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for the copy to wait for the transaction of the first delivery", waitTimeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// duplicates returns inbox_duplicates_total of the inbox as a scrape would
// read it.
func duplicates(t *testing.T, in *inbox.Inbox) float64 {
	t.Helper()
	registry := prometheus.NewRegistry()
	registry.MustRegister(in.Collectors()...)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || len(families[0].GetMetric()) != 1 {
		t.Fatalf("the inbox serves %v, want the one series of inbox_duplicates_total", families)
	}
	return families[0].GetMetric()[0].GetCounter().GetValue()
}
