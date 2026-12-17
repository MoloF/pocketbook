package kafkax

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Nothing of a Send stays in the client once the Send has returned. The
// client sends only when told to, so a record left behind by a Send that ran
// out of time would wait for the next Send and be written by its flush: an
// earlier call's event behind, or among, the events the caller sent after it.
//
// Here Send is held in the middle of its batch until its deadline has
// passed: two messages are with the client and not sent, the rest reaches it
// under a context that is done. Send must come back with nothing confirmed,
// the client must hold nothing, and the next Send must write its own
// messages and no other.
func TestSend_timeoutLeavesNothing(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	const key = "player-1"
	batch := messagesOf(t, topic, key, 1, 2, 3, 4, 5)

	held := newGate(batch[2].Payload)
	producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, kgo.RecordPartitioner(held))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	// The client learns the topic: from then on it asks the partitioner on
	// Send's goroutine, which is where the gate holds it.
	if confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, 0)); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}

	deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	returned := sendAsync(deadline, producer, batch)
	receive(t, held.holding, "Send to reach the message it is held at")
	<-deadline.Done()
	close(held.release)
	got := receive(t, returned, "Send to return after its deadline")

	if !errors.Is(got.err, context.DeadlineExceeded) || got.confirmed != 0 {
		t.Errorf("Send = %d, %v; want 0 and the deadline", got.confirmed, got.err)
	}
	if buffered := producer.client.BufferedProduceRecords(); buffered != 0 {
		t.Errorf("the client holds %d records after Send returned, want none", buffered)
	}

	// The caller goes on with other messages. A record of the batch that ran
	// out of time, still in the client, would be written with them.
	next := messagesOf(t, topic, key, 6, 7)
	if confirmed, err := producer.Send(ctx, next); err != nil || confirmed != len(next) {
		t.Fatalf("the next Send = %d, %v; want %d, nil", confirmed, err, len(next))
	}
	if seqs := seqsIn(ctx, t, topic); !slices.Equal(seqs, []int{0, 6, 7}) {
		t.Errorf("the topic holds the messages %v, want 0, 6 and 7: nothing of the Send that ran out of time", seqs)
	}
}
