// Package inbox keeps a consumer from processing an event twice.
//
// Kafka delivers a message at least once: after a restart, a rebalance or a
// relay that sent an event again, the same event comes a second time. The
// handler of an event therefore works in one transaction and starts it with
// Record: the event_id goes into a table, and the primary key of the table
// lets it in once. A handler that is told the event is not new returns
// without doing anything.
//
// The mark and the changes of the handler commit together or not at all: a
// handler that failed left no mark, and the event is processed when it
// comes again.
//
// # The table
//
// The table comes with the migrations of the package, in migrations/, which
// `make migrate` applies as a history of their own in the schema of the
// service. Neither the migrations nor the queries name a schema: the table
// is found by the search path of the role the service connects under, which
// the stand sets. Check tells at the start of a service whether it is
// there.
//
// The one statement of the package runs in the transaction of the caller,
// and nothing is kept in a session between two transactions: the package
// works through a connection pooler that gives every transaction another
// connection.
//
// Nothing deletes the rows yet.
package inbox

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/inbox/inboxdb"
)

// Migrations are the files of migrations/: the history `make migrate`
// applies from that directory, carried in the binary for a program that has
// to apply it without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Inbox is the inbox of one consumer.
type Inbox struct {
	consumer   string
	queries    *inboxdb.Queries
	duplicates prometheus.Counter
}

// New returns the inbox of the consumer named consumer: the consumer group
// of a service. Two consumers keep apart what they have processed, so each
// of them processes an event once.
func New(consumer string) (*Inbox, error) {
	if consumer == "" {
		return nil, errors.New("inbox consumer: must not be empty")
	}
	return &Inbox{
		consumer: consumer,
		queries:  inboxdb.New(),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "inbox_duplicates_total",
			Help: "Events that were delivered again after they had been processed, and were dropped.",
			// The consumer is a label of its own: two consumers of one
			// process then register their metrics side by side.
			ConstLabels: prometheus.Labels{"consumer": consumer},
		}),
	}, nil
}

// Collectors returns the metrics of the inbox, for Telemetry.Register.
func (in *Inbox) Collectors() []prometheus.Collector {
	return []prometheus.Collector{in.duplicates}
}

// Record notes in tx, the transaction of the handler, that the consumer has
// processed the event, and tells whether this is the first time. It is
// called before the handler changes anything. On false the event was
// processed before: the handler changes nothing and ends its transaction.
//
// eventID is the event_id of the envelope of the event.
//
// While another transaction that recorded the same event is still open,
// Record waits for it to end.
func (in *Inbox) Record(ctx context.Context, tx pgx.Tx, eventID uuid.UUID) (first bool, err error) {
	// Every event that lost its id on the way would otherwise be the same
	// event, and all of them but the first would be dropped as its copies.
	if eventID == uuid.Nil {
		return false, errors.New("inbox: the event has no event_id")
	}

	inserted, err := in.queries.InsertEvent(ctx, tx, inboxdb.InsertEventParams{
		Consumer: in.consumer,
		EventID:  eventID,
	})
	if err != nil {
		return false, fmt.Errorf("inbox: record the event %s: %w", eventID, err)
	}
	if inserted == 0 {
		in.duplicates.Inc()
		return false, nil
	}
	return true, nil
}

// relations are the table of the package and the index of its primary key,
// which is what drops a repeated event.
var relations = []string{"inbox", "inbox_pkey"}

// Check tells whether the table of the package is where its query looks for
// it: in the schema of the role db connects under. A service calls it
// before it starts and does not start on an error; the error names what is
// missing. db is a pool or a connection.
//
// The query names no schema, so it finds the table in the first schema of
// the search path of the role. That has to be the schema of the service:
// with a role whose path leads to public, the inbox of every service that
// uses the package would be the same table.
func Check(ctx context.Context, db inboxdb.DBTX) error {
	queries := inboxdb.New()

	schema, err := queries.CurrentSchema(ctx, db)
	if err != nil {
		return fmt.Errorf("inbox: find the schema of the role: %w", err)
	}
	switch schema {
	case "":
		return errors.New("inbox: the search path of the role names no schema that exists")
	case "public":
		return errors.New("inbox: the role works in the schema public, not in the schema of its service: the stand sets the search path of the role")
	}

	found, err := queries.FindRelations(ctx, db, relations)
	if err != nil {
		return fmt.Errorf("inbox: look for the table in the schema %s: %w", schema, err)
	}
	var missing []string
	for _, name := range relations {
		if !slices.Contains(found, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("inbox: the schema %s has no %s: the migrations of the package are not applied there (make migrate)",
			schema, strings.Join(missing, ", "))
	}
	return nil
}
