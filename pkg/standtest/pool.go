package standtest

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPool gives the test a database of its own, as NewDatabase does, and a
// pool of at most maxConns connections to it, under the service's role and
// through PgBouncer. The pool closes when the test ends, before the database
// is dropped. pool.Config().ConnString() hands the same database to a
// service the test runs.
func (s *Stand) NewPool(ctx context.Context, t testing.TB, maxConns int32) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(s.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("standtest: %v", err)
	}
	config.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatalf("standtest: create the pool: %v", err)
	}
	// Registered after the database's drop, so it runs first.
	t.Cleanup(pool.Close)
	return pool
}

const pollInterval = 20 * time.Millisecond

// Eventually calls done until it reports true and fails the test when wait
// passes first: a test waits for the thing itself, never for a guessed time.
func Eventually(t testing.TB, wait time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s", wait, what)
			return
		}
		time.Sleep(pollInterval)
	}
}
