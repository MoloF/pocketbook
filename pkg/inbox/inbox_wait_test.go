package inbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/inbox"
)

// waitTimeout bounds a single wait.
const waitTimeout = 45 * time.Second

// The moment the contract set leaves out: an event's copy arrives while its
// first delivery is still inside its transaction, as after a rebalance when
// a slow handler has not returned yet. Record of the copy waits for that
// transaction and follows it: after a commit the copy is dropped; after a
// rollback the copy is the event and is processed, since dropping it would
// lose the event with nothing in the inbox to tell.
func TestRecord_waitsForDeliveryInFlight(t *testing.T) {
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
			createHandlerState(ctx, t, pool)
			in, err := inbox.New("settlement")
			if err != nil {
				t.Fatal(err)
			}
			eventID := uuid.Must(uuid.NewV7())

			first := deliverFirst(ctx, t, pool, in, eventID)
			copied := make(chan delivery, 1)
			go func() { copied <- deliverCopy(ctx, pool, in, eventID) }()

			// The database says when the copy waits for the first delivery.
			waitForLockWaiter(ctx, t, pool)
			select {
			case got := <-copied:
				t.Fatalf("Record of the copy returned (%v, %v) while the first delivery was still in its transaction", got.isNew, got.err)
			default:
			}

			end(ctx, t, first, tt.commit)

			var got delivery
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
			if applied, marks := appliedAndRecorded(ctx, t, pool); applied != 1 || marks != 1 {
				t.Errorf("the event was applied %d times and is recorded %d times, want 1 and 1", applied, marks)
			}
			if got := duplicates(t, in); got != tt.wantDuplicates {
				t.Errorf("inbox_duplicates_total = %v, want %v", got, tt.wantDuplicates)
			}
		})
	}
}

// delivery is how a delivery's handler ended.
type delivery struct {
	isNew bool
	err   error
}

// createHandlerState creates what the handlers change: how many times an
// event was applied.
func createHandlerState(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		CREATE TABLE handler_state (applied int NOT NULL);
		INSERT INTO handler_state (applied) VALUES (0)`); err != nil {
		t.Fatal(err)
	}
}

// deliverFirst records the event and applies it in a transaction it leaves
// open; the test ends it.
func deliverFirst(ctx context.Context, t *testing.T, pool *pgxpool.Pool, in *inbox.Inbox, eventID uuid.UUID) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	if isNew, err := in.Record(ctx, tx, eventID); err != nil || !isNew {
		t.Fatalf("Record of the first delivery = %v, %v; want true, nil", isNew, err)
	}
	if _, err := tx.Exec(ctx, `UPDATE handler_state SET applied = applied + 1`); err != nil {
		t.Fatal(err)
	}
	return tx
}

// deliverCopy handles the event's copy in a transaction of its own, as a
// handler does: the mark first, then the change.
func deliverCopy(ctx context.Context, pool *pgxpool.Pool, in *inbox.Inbox, eventID uuid.UUID) delivery {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return delivery{err: err}
	}
	defer func() { _ = tx.Rollback(ctx) }()
	isNew, err := in.Record(ctx, tx, eventID)
	if err != nil || !isNew {
		return delivery{isNew: isNew, err: err}
	}
	if _, err := tx.Exec(ctx, `UPDATE handler_state SET applied = applied + 1`); err != nil {
		return delivery{isNew: true, err: err}
	}
	return delivery{isNew: true, err: tx.Commit(ctx)}
}

// end commits tx, or rolls it back as a failed handler would.
func end(ctx context.Context, t *testing.T, tx pgx.Tx, commit bool) {
	t.Helper()
	finish := tx.Rollback
	if commit {
		finish = tx.Commit
	}
	if err := finish(ctx); err != nil {
		t.Fatal(err)
	}
}

// appliedAndRecorded returns how many times the event was applied and how
// many inbox rows record it.
func appliedAndRecorded(ctx context.Context, t *testing.T, pool *pgxpool.Pool) (applied, marks int) {
	t.Helper()
	err := pool.QueryRow(ctx, `SELECT (SELECT applied FROM handler_state), (SELECT count(*) FROM inbox)`).Scan(&applied, &marks)
	if err != nil {
		t.Fatal(err)
	}
	return applied, marks
}

// waitForLockWaiter returns once a session of the test's database waits for
// a lock: only the database knows. It polls until waitTimeout.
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

// duplicates returns the inbox's inbox_duplicates_total as a scrape reads it.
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
