package ledger

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of this package run against a real PostgreSQL: one container
// for the package, built the way `make up` and `make migrate` build the
// stand, and a database of its own for every test. Package standtest does
// both.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../../.."

// testTimeout is the deadline of the context every test works under: a test
// that waits for a lock forever fails instead of hanging.
const testTimeout = 2 * time.Minute

// theStand is set by TestMain before the first test and never changes.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "inbox", "outbox"),
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// testContext returns the context a test works under.
func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newDatabase gives the test a database of its own and returns a pool of
// conns connections to it under the role of the service, through PgBouncer
// as the service connects. The pool is closed when the test ends.
//
// All the connections are open when the function returns, and so are the
// server connections PgBouncer lends them. A pool opens a connection only
// when it has none idle, PgBouncer opens a server connection only when a
// transaction waits for one, and either takes longer than a whole operation
// of the ledger: left to itself, a test that starts many goroutines would
// run the first of them alone.
//
// PgBouncer lends a database of the tests standtest.TestDatabaseServerConns
// server connections at most. A test with more connections than that runs
// that many transactions at once, and the others wait for a server
// connection in PgBouncer.
func newDatabase(ctx context.Context, t *testing.T, conns int32) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("parse the connection string: %v", err)
	}
	config.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatalf("create the pool: %v", err)
	}
	// Registered after the drop of the database, so it runs before it.
	t.Cleanup(pool.Close)

	// Holding every connection at once makes the pool open them all.
	held := make([]*pgxpool.Conn, 0, conns)
	defer func() {
		for _, conn := range held {
			conn.Release()
		}
	}()
	for range conns {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("connect under the role of the service: %v", err)
		}
		held = append(held, conn)
	}

	// A transaction keeps its server connection to its end, so as many open
	// transactions at once make PgBouncer open as many server connections.
	// One more would wait for a server connection that never comes free.
	open := make([]pgx.Tx, 0, conns)
	for _, conn := range held[:min(conns, standtest.TestDatabaseServerConns)] {
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("open a server connection in PgBouncer: %v", err)
		}
		open = append(open, tx)
	}
	for _, tx := range open {
		if err := tx.Rollback(ctx); err != nil {
			t.Fatalf("give the server connection back to PgBouncer: %v", err)
		}
	}
	return pool
}
