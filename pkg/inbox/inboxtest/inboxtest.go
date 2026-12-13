// Package inboxtest is the contract of package inbox written as tests. A
// service that uses the inbox runs it against its own database: the one
// built by its whole history of migrations, under its own role. What passes
// here is then known to hold in the schema of that service and not only in
// the one the package was written against.
//
// Only tests import it.
package inboxtest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/inbox"
)

// testTimeout is the deadline of the context every test of the set works
// under.
const testTimeout = 2 * time.Minute

// The state a handler of the set changes: one number, which counts the
// times the body of the handler ran to its commit. The set creates the
// table itself, in the schema of the service, next to the inbox.
const createState = `
	CREATE TABLE inboxtest_state (applied int NOT NULL);
	INSERT INTO inboxtest_state (applied) VALUES (0)`

// Run runs the set. newDatabase returns a pool, under the role of the
// service, to a database that no other test uses: one built by the whole
// history of the service and closed when its test ends. Every test of the
// set asks for one.
func Run(t *testing.T, newDatabase func(t *testing.T) *pgxpool.Pool) {
	tests := []struct {
		name string
		run  func(t *testing.T, pool *pgxpool.Pool)
	}{
		{"the table is in the schema of the role", tableIsInPlace},
		{"an event delivered again changes nothing", repeatedDeliveryChangesNothing},
		{"an event delivered fifty times at once is processed once", deliveriesAtOnceHaveOneEffect},
		{"a handler that rolled back left no mark", rollbackLeavesNoMark},
		{"two consumers process the same event each", consumersKeepApart},
		{"an event without an id is refused", eventWithoutIDIsRefused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t, newDatabase(t))
		})
	}
}

func tableIsInPlace(t *testing.T, pool *pgxpool.Pool) {
	if err := inbox.Check(testContext(t), pool); err != nil {
		t.Errorf("Check = %v, want nil on the migrated schema of the service", err)
	}
}

func repeatedDeliveryChangesNothing(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	in := newInbox(t, "settlement")
	eventID := uuid.Must(uuid.NewV7())

	first, err := handle(ctx, pool, in, eventID, nil)
	if err != nil || !first {
		t.Fatalf("the first delivery: first = %v, error %v; want true, nil", first, err)
	}
	if got := duplicates(t, in); got != 0 {
		t.Errorf("inbox_duplicates_total = %v after the first delivery, want 0", got)
	}

	first, err = handle(ctx, pool, in, eventID, nil)
	if err != nil || first {
		t.Fatalf("the second delivery: first = %v, error %v; want false, nil", first, err)
	}
	if got := applied(ctx, t, pool); got != 1 {
		t.Errorf("the body of the handler ran %d times for one event delivered twice, want 1", got)
	}
	if got := duplicates(t, in); got != 1 {
		t.Errorf("inbox_duplicates_total = %v after the repeated delivery, want 1", got)
	}
	if got := marks(ctx, t, pool); got != 1 {
		t.Errorf("%d rows in the inbox, want the 1 of the event", got)
	}
}

func deliveriesAtOnceHaveOneEffect(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	in := newInbox(t, "settlement")
	eventID := uuid.Must(uuid.NewV7())
	const deliveries = 50

	var (
		group  sync.WaitGroup
		mu     sync.Mutex
		firsts int
		failed []error
	)
	start := make(chan struct{})
	for range deliveries {
		group.Go(func() {
			<-start
			first, err := handle(ctx, pool, in, eventID, nil)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed = append(failed, err)
			}
			if first {
				firsts++
			}
		})
	}
	close(start)
	group.Wait()

	if len(failed) != 0 {
		t.Fatalf("%d of the %d deliveries failed, the first with: %v", len(failed), deliveries, failed[0])
	}
	if firsts != 1 || applied(ctx, t, pool) != 1 {
		t.Errorf("%d deliveries were told the event is new and the body of the handler ran %d times, want 1 and 1",
			firsts, applied(ctx, t, pool))
	}
	if got := duplicates(t, in); got != deliveries-1 {
		t.Errorf("inbox_duplicates_total = %v, want %d: every delivery but one", got, deliveries-1)
	}
}

func rollbackLeavesNoMark(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	in := newInbox(t, "settlement")
	eventID := uuid.Must(uuid.NewV7())

	errBody := errors.New("the body of the handler failed")
	first, err := handle(ctx, pool, in, eventID, errBody)
	if !errors.Is(err, errBody) || !first {
		t.Fatalf("the failed delivery: first = %v, error %v; want true and the error of the body", first, err)
	}
	if marks(ctx, t, pool) != 0 || applied(ctx, t, pool) != 0 {
		t.Fatalf("after the rollback: %d rows in the inbox, the state changed %d times; want 0 and 0",
			marks(ctx, t, pool), applied(ctx, t, pool))
	}

	// The event comes again, as Kafka delivers it after a failed handler,
	// and is processed as a new one.
	first, err = handle(ctx, pool, in, eventID, nil)
	if err != nil || !first {
		t.Fatalf("the delivery after the rollback: first = %v, error %v; want true, nil", first, err)
	}
	if got := applied(ctx, t, pool); got != 1 {
		t.Errorf("the body of the handler ran to its commit %d times, want 1", got)
	}
	if got := duplicates(t, in); got != 0 {
		t.Errorf("inbox_duplicates_total = %v, want 0: the event was never processed twice", got)
	}
}

func consumersKeepApart(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	eventID := uuid.Must(uuid.NewV7())

	for _, consumer := range []string{"settlement", "realtime"} {
		in := newInbox(t, consumer)
		first, err := handle(ctx, pool, in, eventID, nil)
		if err != nil || !first {
			t.Errorf("the consumer %s: first = %v, error %v; want true, nil: it has not seen the event", consumer, first, err)
		}
	}
	if got := marks(ctx, t, pool); got != 2 {
		t.Errorf("%d rows in the inbox, want 2: one of each consumer", got)
	}
}

func eventWithoutIDIsRefused(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	prepareState(ctx, t, pool)
	in := newInbox(t, "settlement")

	if first, err := handle(ctx, pool, in, uuid.Nil, nil); err == nil {
		t.Errorf("first = %v, error nil for the zero UUID; want an error", first)
	}
	if marks(ctx, t, pool) != 0 || applied(ctx, t, pool) != 0 {
		t.Errorf("%d rows in the inbox, the state changed %d times; want 0 and 0",
			marks(ctx, t, pool), applied(ctx, t, pool))
	}
}

// handle is the handler of an event as a service writes it: one
// transaction, the mark first, then the change. bodyErr is the error the
// body of the handler ends with; nil: it succeeds.
func handle(ctx context.Context, pool *pgxpool.Pool, in *inbox.Inbox, eventID uuid.UUID, bodyErr error) (first bool, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	// Does nothing after a commit.
	defer func() { _ = tx.Rollback(ctx) }()

	first, err = in.Record(ctx, tx, eventID)
	if err != nil || !first {
		return first, err
	}
	if _, err := tx.Exec(ctx, `UPDATE inboxtest_state SET applied = applied + 1`); err != nil {
		return true, err
	}
	if bodyErr != nil {
		return true, bodyErr
	}
	return true, tx.Commit(ctx)
}

func prepareState(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, createState); err != nil {
		t.Fatalf("create the state of the handlers: %v", err)
	}
}

// applied returns how many times the body of a handler ran to its commit.
func applied(ctx context.Context, t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT applied FROM inboxtest_state`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// marks returns how many rows the inbox holds.
func marks(ctx context.Context, t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inbox`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func newInbox(t *testing.T, consumer string) *inbox.Inbox {
	t.Helper()
	in, err := inbox.New(consumer)
	if err != nil {
		t.Fatal(err)
	}
	return in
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
	if len(families) != 1 || families[0].GetName() != "inbox_duplicates_total" || len(families[0].GetMetric()) != 1 {
		t.Fatalf("the inbox serves %v, want the one series of inbox_duplicates_total", families)
	}
	return families[0].GetMetric()[0].GetCounter().GetValue()
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}
