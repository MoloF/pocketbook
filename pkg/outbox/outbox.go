// Package outbox carries the events of a service to Kafka so that an event
// exists exactly when the change it tells of does.
//
// A service cannot write to PostgreSQL and to Kafka in one step. So it
// writes the event into a table, with Add, in the transaction that makes the
// change: the two commit together or not at all. A Relay then moves the
// events from the table to Kafka.
//
// # What is guaranteed
//
// No event is lost. An event is marked sent only after Kafka has confirmed
// it, so a relay that dies anywhere before the mark leaves the event in the
// queue, and the next relay sends it.
//
// An event can arrive more than once: after a relay died between the send
// and the mark, and when two relays send at the same time. A consumer drops
// the copy by the event_id, which is what package inbox is for.
//
// The events of one key arrive in the order of their seq, the number the
// database gave each at its insert: every relay sends the head of the queue
// in that order, and never an event while an earlier one of the queue is
// still not confirmed. Two relays that send at once therefore write copies,
// but the first copy of an event is never behind the first copy of a later
// event of its key.
//
// # The contract with the caller
//
// The order above is the order of seq, and the caller has to make it the
// order of its changes: the transactions that write events of one key must
// take the same row lock before they call Add and hold it until they
// commit. In wallet-service that lock is the one on the account rows of the
// player. Without it two transactions can commit in the other order than
// they took their seq in. The relay does not wait for a row it cannot see
// yet, so the event with the larger seq is then sent first.
//
// Add is called with the transaction of the business change and neither
// commits it nor rolls it back.
//
// # The tables
//
// The tables come with the migrations of the package, in migrations/, which
// `make migrate` applies as a history of their own in the schema of the
// service. Neither the migrations nor the queries name a schema: the tables
// are found by the search path of the role the service connects under,
// which the stand sets. Check tells at the start of a service whether they
// are there.
//
// The status of an event is text: pending, sent or failed. The package
// writes the first two. failed is for an operator: an event that can never
// be sent holds the queue behind it, and setting it to failed by hand takes
// it out.
//
// Every statement of the package stands alone or runs in the transaction of
// the caller. Nothing is kept in a session between two transactions: no
// session lock, no SET, no temporary table, no cursor. The package therefore
// works through a connection pooler that gives every transaction another
// connection.
package outbox

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
)

// Migrations are the files of migrations/: the history `make migrate`
// applies from that directory, carried in the binary for a program that has
// to apply it without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Message is an event of the contracts: a generated protobuf message whose
// first field is the common envelope.
type Message interface {
	proto.Message
	GetEnvelope() *commonv1.Envelope
}

// Event is one event to send.
type Event struct {
	// Topic is the Kafka topic the event goes to.
	Topic string
	// Key chooses the partition. The events of one key reach a consumer in
	// the order they were written in: see the contract of the package.
	Key string
	// Message is the event itself. Its type and its event_id are read from
	// it: the header that names the type and the id of the row cannot
	// differ from what the message says.
	Message Message
}

// Add writes the event into the outbox in tx, the transaction of the change
// the event tells of. The event is sent after tx commits and is gone with a
// rollback.
//
// The trace of ctx is stored with the event, and the Kafka message carries
// it on.
//
// An event that could never be sent is refused here, before anything is
// written: it would stand at the head of the queue for ever.
func Add(ctx context.Context, tx pgx.Tx, event Event) error {
	switch {
	case event.Topic == "":
		return errors.New("outbox: the event has no topic")
	case event.Key == "":
		// Without a key the message would land on any partition, and its
		// order among the events of its entity would be lost.
		return errors.New("outbox: the event has no key")
	case event.Message == nil || !event.Message.ProtoReflect().IsValid():
		return errors.New("outbox: the event has no message")
	}
	eventType := string(event.Message.ProtoReflect().Descriptor().FullName())

	envelope := event.Message.GetEnvelope()
	if envelope == nil {
		return fmt.Errorf("outbox: the event %s has no envelope", eventType)
	}
	id, err := uuid.Parse(envelope.GetEventId())
	if err != nil {
		return fmt.Errorf("outbox: the event_id of the event %s is not a UUID: %w", eventType, err)
	}
	if id == uuid.Nil {
		return fmt.Errorf("outbox: the event_id of the event %s is the zero UUID", eventType)
	}

	payload, err := proto.Marshal(event.Message)
	if err != nil {
		return fmt.Errorf("outbox: encode the event %s: %w", eventType, err)
	}

	headers := map[string]string{}
	if traceParent := obs.TraceParent(ctx); traceParent != "" {
		headers[kafkax.HeaderTraceParent] = traceParent
	}
	// The message the relay will make of the row. One the producer would
	// refuse, because it is larger than a Kafka message may be, is refused
	// here: the relay could never send it.
	message := kafkax.Message{Topic: event.Topic, Key: event.Key, EventType: eventType, Payload: payload, Headers: headers}
	if err := message.Validate(); err != nil {
		return fmt.Errorf("outbox: the event %s cannot be sent: %w", eventType, err)
	}
	encodedHeaders, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: encode the headers of the event %s: %w", eventType, err)
	}

	err = outboxdb.New().InsertEvent(ctx, tx, outboxdb.InsertEventParams{
		ID:           id,
		EventType:    eventType,
		Topic:        event.Topic,
		PartitionKey: event.Key,
		Headers:      encodedHeaders,
		Payload:      payload,
	})
	if err != nil {
		return fmt.Errorf("outbox: store the event %s: %w", eventType, err)
	}
	return nil
}
