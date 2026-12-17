package settlement

import (
	"os"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The service runs on a stand database built by its whole migration history
// and reached through PgBouncer, against a Kafka broker of the package's own.

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../.."

// testTimeout bounds the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "settlement",
			Histories: standtest.ServiceHistories("settlement", "inbox", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}
