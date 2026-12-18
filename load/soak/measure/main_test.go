package measure

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// theStand holds the PostgreSQL, PgBouncer, Redis and Kafka the probes read.
// TestMain sets it before the first test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running.
func TestMain(m *testing.M) {
	// The tests judge the RSS on every system, as the CI runner does; a
	// footprint test turns footprints on for itself.
	FootprintMeasured = false
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: "../../..",
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
		},
		Redis: true,
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// newDatabase makes a database of its own for the test on the stand and
// returns its connection string.
func newDatabase(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return theStand.NewDatabase(ctx, t)
}
