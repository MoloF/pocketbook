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

// Migrations is the history `make migrate` applies, embedded for a program
// that runs without the source tree.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Message is a generated event: a protobuf message whose first field is the
// common envelope.
type Message interface {
	proto.Message
	GetEnvelope() *commonv1.Envelope
}

// Event is an event to send.
type Event struct {
	Topic string
	// Key picks the partition: a consumer gets one key's events in the order
	// they were written, given the caller's lock the package doc names.
	Key string
	// Message is the event itself. The type header and the row id are read
	// from it, so they cannot disagree with the message.
	Message Message
}

// Add writes the event into the outbox within tx, the transaction that makes
// the change the event reports: the event is sent after tx commits and is
// gone if tx rolls back. The event keeps ctx's trace, and the Kafka message
// carries it on.
//
// An event that could never be sent is refused before anything is written:
// it would block the head of the queue for ever.
func Add(ctx context.Context, tx pgx.Tx, event Event) error {
	switch {
	case event.Topic == "":
		return errors.New("outbox: the event has no topic")
	case event.Key == "":
		// Without a key the message lands on any partition and loses its
		// place among its entity's events.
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
	// The message the relay will build from the row. One the producer would
	// refuse as too large for Kafka is refused here: the relay could never
	// send it.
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
