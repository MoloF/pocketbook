package outbox_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// diesAfterSend is the producer of a relay that is killed between the send
// and the mark: it writes the messages to Kafka and then never returns, so
// the relay never learns that they are written and never marks them.
type diesAfterSend struct {
	kafka *kafkax.Producer
	// sent is closed once the messages are in Kafka.
	sent chan struct{}
	// buried lets the goroutine of the dead relay go when the test ends.
	buried chan struct{}
	once   sync.Once
}

func (p *diesAfterSend) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	// The send is given all the time it needs: the relay is to die after a
	// send that succeeded, whatever the deadline of its iteration was.
	confirmed, err := p.kafka.Send(context.Background(), messages)
	if err != nil {
		return confirmed, err
	}
	p.once.Do(func() { close(p.sent) })
	<-p.buried
	return 0, errors.New("the relay of the test is dead")
}

// recorder passes the messages on to Kafka and keeps the ones Kafka has
// confirmed.
type recorder struct {
	kafka *kafkax.Producer

	mu        sync.Mutex
	confirmed []kafkax.Message
}

func (p *recorder) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	confirmed, err := p.kafka.Send(ctx, messages)
	p.mu.Lock()
	p.confirmed = append(p.confirmed, messages[:confirmed]...)
	p.mu.Unlock()
	return confirmed, err
}

func (p *recorder) sent() []kafkax.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]kafkax.Message(nil), p.confirmed...)
}

// RM-0004 AC-01: a relay is killed between the send and the mark, and the event is
// not lost. The lease of the dead relay runs out, another relay takes it,
// finds the event still pending and sends it again, under the same
// event_id: a consumer can tell the copy.
func TestRelayKilledAfterPublish(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	topic := theStand.NewTopic(ctx, t, 1)
	kafka := newProducer(t)

	message := outboxtest.NewEvent(1)
	eventID := message.GetEnvelope().GetEventId()
	add(ctx, t, pool, topic, "player-1", message)

	// The one time of the test: how long the lease of the dead relay lasts.
	// The second relay sends when it has run out, and not before. A lease
	// cannot be shorter than the iteration and the two seconds of the mark.
	dying := relayConfig()
	dying.IterationTimeout = 250 * time.Millisecond
	dying.LeaseTTL = 2500 * time.Millisecond
	dead := &diesAfterSend{kafka: kafka, sent: make(chan struct{}), buried: make(chan struct{})}
	startRelay(t, dying, pool, dead, io.Discard)
	// Registered after the stop of the relay, so it runs before it: the
	// goroutine of the dead relay is let out of its send and can then be
	// stopped like any other.
	t.Cleanup(func() { close(dead.buried) })

	receive(t, dead.sent, "the first relay to write the event to Kafka")
	if got := count(ctx, t, pool, "status = 'pending'"); got != 1 {
		t.Fatalf("%d pending events after the relay died before the mark, want the 1 it had sent", got)
	}

	survivor := &recorder{kafka: kafka}
	startRelay(t, relayConfig(), pool, survivor, io.Discard)
	eventually(t, "the second relay to mark the event sent", func() bool {
		return count(ctx, t, pool, "status = 'sent' AND published_at IS NOT NULL") == 1
	})

	resent := survivor.sent()
	if len(resent) != 1 {
		t.Fatalf("the second relay sent %d events, want the 1 the dead relay left pending", len(resent))
	}
	records := readTopic(ctx, t, topic)
	if len(records) != 2 {
		t.Fatalf("the topic holds %d records, want 2: the event from the relay that died and from the one that took over", len(records))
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

// failsFirst fails the first sends without writing anything, then holds the
// next one at a gate until the test opens it, and passes everything on to
// Kafka from there.
type failsFirst struct {
	kafka    *kafkax.Producer
	failures int

	mu    sync.Mutex
	calls int
	// atGate is closed when the first send that is not to fail has arrived.
	atGate chan struct{}
	gate   chan struct{}
}

func (p *failsFirst) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	call := p.calls
	p.calls++
	p.mu.Unlock()

	if call < p.failures {
		return 0, errors.New("the broker of the test is away")
	}
	if call == p.failures {
		close(p.atGate)
	}
	select {
	case <-p.gate:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	return p.kafka.Send(ctx, messages)
}

// A send that failed leaves the event pending, however often it fails, and
// the event is sent once Kafka is back.
func TestFailedSendLeavesTheEventPending(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	topic := theStand.NewTopic(ctx, t, 1)

	add(ctx, t, pool, topic, "player-1", outboxtest.NewEvent(1))

	const failures = 5
	flaky := &failsFirst{kafka: newProducer(t), failures: failures, atGate: make(chan struct{}), gate: make(chan struct{})}
	startRelay(t, relayConfig(), pool, flaky, io.Discard)

	receive(t, flaky.atGate, "the relay to try again after its failed sends")
	if got := count(ctx, t, pool, "status = 'pending' AND published_at IS NULL"); got != 1 {
		t.Fatalf("%d pending events after %d failed sends, want the 1 event still pending", got, failures)
	}

	close(flaky.gate)
	eventually(t, "the event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 1
	})
	if records := readTopic(ctx, t, topic); len(records) != 1 {
		t.Errorf("the topic holds %d records, want the 1 event", len(records))
	}
}
