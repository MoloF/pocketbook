package outbox

import (
	"context"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
	"github.com/MoloF/pocketbook/pkg/pgcheck"
)

// relations are the tables and the indexes the queries of the package need.
// Without the two indexes the relay and the cleanup would scan the whole
// table at every turn.
var relations = []string{
	"outbox_events",
	"outbox_relay_lease",
	"outbox_pending_claim",
	"outbox_cleanup",
}

// Check tells whether the tables and the indexes of the package are where
// its queries look for them: in the schema of the role db connects under,
// which is not public. A service calls it before it starts and does not
// start on an error; the error names what is missing. db is a pool or a
// connection.
func Check(ctx context.Context, db outboxdb.DBTX) error {
	return pgcheck.Relations(ctx, db, "outbox", relations)
}
