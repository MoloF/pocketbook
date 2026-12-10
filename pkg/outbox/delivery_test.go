package outbox_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// delivered is what the handler of a consumer was called with.
type delivered struct {
	event   *commonv1.Envelope
	traceID string
}

// An event on its whole way: Add, the relay, Kafka, a consumer of package
// kafkax. The message says what it is in its event-type header, lies under
// the key of the event and carries the event_id the row of the outbox has;
// the handler works in the trace of the call of Add.
func TestEventReachesAConsumerAsItWasWritten(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	topic := theStand.NewTopic(ctx, t, 1)

	const traceID = "0af7651916cd43dd8448eb211c80319c"
	addCtx := contextWithTrace(ctx, t, traceID)
	message := outboxtest.NewEvent(42)
	eventID := message.GetEnvelope().GetEventId()
	// In the trace of the caller, as a service writes its events.
	add(addCtx, t, pool, topic, "player-1", message)

	var rowID uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT id FROM outbox_events`).Scan(&rowID); err != nil {
		t.Fatal(err)
	}
	if rowID.String() != eventID {
		t.Errorf("id of the row of the outbox = %s, want the event_id of the envelope %s", rowID, eventID)
	}

	startRelay(t, relayConfig(), pool, newProducer(t), io.Discard)
	received := consume(t, topic)

	got := receive(t, received, "the consumer to be handed the event")
	if got.event.GetEventId() != eventID || got.event.GetEntityVersion() != 42 {
		t.Errorf("the handler got the event %v, want event_id %s and entity_version 42", got.event, eventID)
	}
	if got.traceID != traceID {
		t.Errorf("the handler works in the trace %s, want the trace of the call of Add, %s", got.traceID, traceID)
	}

	records := readTopic(ctx, t, topic)
	if len(records) != 1 {
		t.Fatalf("the topic holds %d records, want 1", len(records))
	}
	record := records[0]
	if want := string(message.ProtoReflect().Descriptor().FullName()); header(record, kafkax.HeaderEventType) != want {
		t.Errorf("%s header = %q, want the full name of the message %q", kafkax.HeaderEventType, header(record, kafkax.HeaderEventType), want)
	}
	if string(record.Key) != "player-1" {
		t.Errorf("key of the message = %q, want the key of the event %q", record.Key, "player-1")
	}
	if want := obs.TraceParent(addCtx); header(record, kafkax.HeaderTraceParent) != want {
		t.Errorf("%s header = %q, want that of the call of Add %q", kafkax.HeaderTraceParent, header(record, kafkax.HeaderTraceParent), want)
	}
}

// consume starts a consumer of the topic and returns what its handler is
// called with. The consumer is stopped when the test ends.
func consume(t *testing.T, topic string) <-chan delivered {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	watchdogConfig := obs.DefaultWatchdogConfig()
	watchdogConfig.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(logger, watchdogConfig)
	if err != nil {
		t.Fatal(err)
	}

	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers = theStand.KafkaBrokers(t)
	cfg.Group = topic + "-group"
	cfg.Topics = []string{topic}
	cfg.FetchMaxWait = 100 * time.Millisecond
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}

	received := make(chan delivered, 16)
	err = kafkax.Handle(consumer, func(ctx context.Context, event *commonv1.Envelope) error {
		received <- delivered{event: event, traceID: trace.SpanContextFromContext(ctx).TraceID().String()}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := receive(t, done, "the consumer to stop"); err != nil {
			t.Errorf("Run of the consumer returned %v, want nil", err)
		}
	})
	return received
}

// contextWithTrace returns a context that carries a span of the trace with
// the given identifier.
func contextWithTrace(ctx context.Context, t *testing.T, traceID string) context.Context {
	t.Helper()
	id, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		t.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex("b7ad6b7169203331")
	if err != nil {
		t.Fatal(err)
	}
	return trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    id,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
}
