package app

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/idem/idemtest"
	"github.com/MoloF/pocketbook/pkg/inbox/inboxtest"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// The shared packages that own tables bring their contract with them as a
// set of tests. The service runs each set on its own database: the one
// built by the whole history of wallet-service, the packages first and the
// service after them, under the role wallet. What the packages promise is
// then known to hold in this schema, next to the tables of the ledger.

func TestOutboxContract(t *testing.T) {
	outboxtest.Run(t, newServiceDatabase)
}

func TestInboxContract(t *testing.T) {
	inboxtest.Run(t, newServiceDatabase)
}

// The keys of PlaceBet: among the set, every wrong row of the table of the
// keys is refused by the database in the schema of the service.
func TestIdemContract(t *testing.T) {
	idemtest.Run(t, newServiceDatabase)
}

// newServiceDatabase gives a test a database of its own and returns a pool
// to it under the role of the service. The pool is closed when the test
// ends.
func newServiceDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return testPool(ctx, t, theStand.NewDatabase(ctx, t))
}
