package outbox

import (
	"context"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
	"github.com/MoloF/pocketbook/pkg/pgcheck"
)

// relations are what the package's queries need. Without the two indexes
// the relay and the cleanup would scan the whole table every turn.
var relations = []string{
	"outbox_events",
	"outbox_relay_lease",
	"outbox_pending_claim",
	"outbox_cleanup",
}

// Check reports whether the package's tables and indexes lie where its
// queries look: in the schema of db's role, which must not be public. A
// service calls it before it starts and does not start on an error, which
// names what is missing. db is a pool or a connection.
func Check(ctx context.Context, db outboxdb.DBTX) error {
	return pgcheck.Relations(ctx, db, "outbox", relations)
}
