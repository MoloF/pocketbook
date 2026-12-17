package wallet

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
// wallet-service's whole migration history builds, the packages first and
// the service after them, under the role wallet. What the packages promise
// then holds in this schema, next to the ledger's tables.

func TestOpenPools_outboxContract(t *testing.T) {
	outboxtest.Run(t, newServiceDatabase)
}

func TestOpenPools_inboxContract(t *testing.T) {
	inboxtest.Run(t, newServiceDatabase)
}

// The idempotency keys: among the set, the database refuses every wrong row
// of the keys' table in the service's schema.
func TestOpenPools_idemContract(t *testing.T) {
	idemtest.Run(t, newServiceDatabase)
}

// newServiceDatabase gives a test a database of its own and returns a pool
// to it under the service's role. The pool is closed when the test ends.
func newServiceDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return testPool(ctx, t, theStand.NewDatabase(ctx, t))
}
