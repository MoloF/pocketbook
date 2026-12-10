package inbox_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of this package run against a real PostgreSQL: one container
// for the package, from the image of the stand, and a database of its own
// for every test.
//
// The database is built by the history of the package alone, under the role
// of a service, wallet: the package has to work in a schema that holds
// nothing but its own table.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// testTimeout is the deadline of the context every test works under.
const testTimeout = 2 * time.Minute

// theStand is set by TestMain before the first test and never changes.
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

// newPool gives the test a database of its own and returns a pool to it
// under the role of the service. The pool is closed when the test ends.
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
