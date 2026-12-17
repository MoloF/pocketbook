package inbox_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests run against a real PostgreSQL, one container per package and a
// database per test. The database holds the package's own history alone,
// under wallet-service's role: the package must work in a schema with
// nothing but its table.

const repoRoot = "../.."

const testTimeout = 2 * time.Minute

// theStand is set by TestMain and never changes.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: []standtest.History{standtest.PackageHistory("wallet", "inbox")},
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newPool gives the test its own database and returns a pool to it under
// the service's role, closed when the test ends.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := testContext(t)
	pool, err := pgxpool.New(ctx, theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("create the pool: %v", err)
	}
	// Registered after the drop of the database, so it runs before it.
	t.Cleanup(pool.Close)
	return pool
}
