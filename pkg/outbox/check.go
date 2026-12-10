package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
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
// its queries look for them: in the schema of the role db connects under.
// A service calls it before it starts and does not start on an error; the
// error names what is missing. db is a pool or a connection.
//
// The queries name no schema, so they find the tables in the first schema of
// the search path of the role. That has to be the schema of the service:
// with a role whose path leads to public, the tables of every service that
// uses the package would be the same tables.
func Check(ctx context.Context, db outboxdb.DBTX) error {
	queries := outboxdb.New()

	schema, err := queries.CurrentSchema(ctx, db)
	if err != nil {
		return fmt.Errorf("outbox: find the schema of the role: %w", err)
	}
	switch schema {
	case "":
		return errors.New("outbox: the search path of the role names no schema that exists")
	case "public":
		return errors.New("outbox: the role works in the schema public, not in the schema of its service: the stand sets the search path of the role")
	}

	found, err := queries.FindRelations(ctx, db, relations)
	if err != nil {
		return fmt.Errorf("outbox: look for the tables in the schema %s: %w", schema, err)
	}
	var missing []string
	for _, name := range relations {
		if !slices.Contains(found, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("outbox: the schema %s has no %s: the migrations of the package are not applied there (make migrate)",
			schema, strings.Join(missing, ", "))
	}
	return nil
}
