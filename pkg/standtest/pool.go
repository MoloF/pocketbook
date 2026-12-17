package standtest

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPool gives the test a database of its own, as NewDatabase does, and a
// pool to it of at most maxConns connections, under the role of the service
// and through PgBouncer. The pool closes when the test ends, before its
// database is dropped. pool.Config().ConnString() is the connection string,
// for a service the test runs on the same database.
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
	// Registered after the drop of the database, so it runs before it.
	t.Cleanup(pool.Close)
	return pool
}

// pollInterval is how often Eventually looks.
const pollInterval = 20 * time.Millisecond

// Eventually calls done until it reports true, and fails the test when it
// has not within wait: a test waits for the thing itself, never for a
// guessed time.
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
