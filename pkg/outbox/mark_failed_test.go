package outbox_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// holdsSecond passes the first send on to Kafka at once and holds every
// later one at a gate until the test opens it.
type holdsSecond struct {
	kafka *kafkax.Producer

	mu    sync.Mutex
	calls int
	// atGate is closed when the second send has arrived.
	atGate chan struct{}
	gate   chan struct{}
}

func (p *holdsSecond) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	call := p.calls
	p.calls++
	p.mu.Unlock()

	if call == 0 {
		return p.kafka.Send(ctx, messages)
	}
	if call == 1 {
		close(p.atGate)
	}
	select {
	case <-p.gate:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	return p.kafka.Send(ctx, messages)
}

// The mark fails after a send that succeeded: the relay is alive, Kafka has
// the event, and the database refuses the UPDATE. The event stays pending,
// the relay says so in its log, and its next iteration sends the event
// again, under the same event_id, and marks it.
func TestFailedMarkLeavesTheEventPending(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	topic := theStand.NewTopic(ctx, t, 1)

	// The database of the test refuses every UPDATE of an event until the
	// trigger is dropped. Taking the lease and reading the queue go on.
	for _, statement := range []string{
		`CREATE FUNCTION refuse_the_mark() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'the database of the test refuses the mark'; END $$`,
		`CREATE TRIGGER refuse_the_mark BEFORE UPDATE ON outbox_events
			FOR EACH ROW EXECUTE FUNCTION refuse_the_mark()`,
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	message := outboxtest.NewEvent(1)
	eventID := message.GetEnvelope().GetEventId()
	add(ctx, t, pool, topic, "player-1", message)

	kafka := &holdsSecond{kafka: newProducer(t), atGate: make(chan struct{}), gate: make(chan struct{})}
	log := &lockedBuffer{}
	startRelay(t, relayConfig(), pool, kafka, log)

	// The second send has arrived: the iteration of the first one is over,
	// with its mark refused.
	receive(t, kafka.atGate, "the relay to send the event again after the failed mark")
	if got := count(ctx, t, pool, "status = 'pending' AND published_at IS NULL"); got != 1 {
		t.Fatalf("%d pending events after the mark failed, want the 1 event still pending", got)
	}
	if records := readTopic(ctx, t, topic); len(records) != 1 {
		t.Fatalf("the topic holds %d records before the second send, want the 1 of the send that succeeded", len(records))
	}
	var failures []map[string]any
	for _, line := range logLines(t, log.String()) {
		if line["msg"] == "outbox relay iteration failed, it is tried again" {
			failures = append(failures, line)
		}
	}
	if len(failures) != 1 {
		t.Fatalf("the relay reported %d failed iterations, want the 1 whose mark was refused:\n%s", len(failures), log.String())
	}
	if reason, _ := failures[0]["error"].(string); failures[0]["level"] != "WARN" || !strings.Contains(reason, "mark 1 events sent") {
		t.Errorf("the failed iteration is logged as %v, want a WARN line that names the mark of 1 event", failures[0])
	}

	if _, err := pool.Exec(ctx, `DROP TRIGGER refuse_the_mark ON outbox_events`); err != nil {
		t.Fatal(err)
	}
	close(kafka.gate)
	eventually(t, "the event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent' AND published_at IS NOT NULL") == 1
	})

	records := readTopic(ctx, t, topic)
	if len(records) != 2 {
		t.Fatalf("the topic holds %d records, want 2: the event from the send whose mark failed and from the next one", len(records))
	}
	for _, record := range records {
		var envelope commonv1.Envelope
		if err := proto.Unmarshal(record.Value, &envelope); err != nil {
			t.Fatalf("offset %d: %v", record.Offset, err)
		}
		if envelope.GetEventId() != eventID {
			t.Errorf("offset %d carries the event_id %s, want %s both times", record.Offset, envelope.GetEventId(), eventID)
		}
	}
}
