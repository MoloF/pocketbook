// Package inbox keeps a consumer from processing an event twice: a handler
// starts its transaction with Record, and the table's primary key lets each
// consumer's event_id in once. The mark commits or rolls back with the
// handler's changes, so a failed handler leaves no mark and the event is
// processed when it comes again.
//
// The package owns its table and its migrations, names no schema and keeps
// no session state. Nothing deletes the rows yet.
//
// Shared package (MEC-PACKAGES, MEC-OUTBOX).
package inbox

import (
	"context"
	"embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/inbox/inboxdb"
	"github.com/MoloF/pocketbook/pkg/pgcheck"
)

// Migrations is the history `make migrate` applies, embedded for a program
// that runs without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Inbox is one consumer's inbox.
type Inbox struct {
	consumer   string
	queries    *inboxdb.Queries
	duplicates prometheus.Counter
}

// New returns the inbox of consumer, a service's consumer group. Consumers
// keep apart what they processed, so each processes an event once.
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
			// A label, so two consumers in one process register side by
			// side.
			ConstLabels: prometheus.Labels{"consumer": consumer},
		}),
	}, nil
}

// Collectors returns the inbox metrics, for Telemetry.Register.
func (in *Inbox) Collectors() []prometheus.Collector {
	return []prometheus.Collector{in.duplicates}
}

// Record notes in tx, the handler's transaction, that the consumer processed
// the event, and reports whether this is the first time. The handler calls
// it before changing anything; on false it changes nothing and ends its
// transaction. eventID is the envelope's event_id.
//
// While another open transaction has recorded the same event, Record waits
// for it to end.
func (in *Inbox) Record(ctx context.Context, tx pgx.Tx, eventID uuid.UUID) (first bool, err error) {
	// Otherwise every event that lost its id would be one event, and all but
	// the first would be dropped as copies.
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

// relations are the table and its primary key, which drops a repeated
// event.
var relations = []string{"inbox", "inbox_pkey"}

// Check reports whether the package's table lies where its queries look: in
// the schema of db's role, which must not be public. A service calls it
// before it starts and does not start on an error, which names what is
// missing. db is a pool or a connection.
func Check(ctx context.Context, db inboxdb.DBTX) error {
	return pgcheck.Relations(ctx, db, "inbox", relations)
}
