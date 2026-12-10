package kafkax

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Nothing of a Send stays in the client once the Send has returned. The
// client sends only when it is told to, so a record left behind by a Send
// that ran out of time would wait there for the next Send and be written by
// its flush: an event of an earlier call behind, or among, the events the
// caller sent after it.
//
// Here Send is held in the middle of its batch until its deadline has
// passed: two messages are with the client and not sent, the rest reaches it
// under a context that is done. Send must come back with nothing confirmed,
// the client must hold nothing, and the next Send must write its own
// messages and no other.
func TestSendThatRanOutOfTimeLeavesNothingInTheClient(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)

	const key = "player-1"
	message := func(seq int) Message {
		return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
	}
	batch := []Message{message(1), message(2), message(3), message(4), message(5)}

	held := &gate{
		Partitioner: kgo.StickyKeyPartitioner(nil),
		held:        batch[2].Payload,
		holding:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, kgo.RecordPartitioner(held))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	// The client learns the topic: from then on it asks the partitioner on
	// the goroutine of Send, which is where the gate holds it.
	if confirmed, err := producer.Send(ctx, []Message{message(0)}); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}

	deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	type result struct {
		confirmed int
		err       error
	}
	returned := make(chan result, 1)
	go func() {
		confirmed, err := producer.Send(deadline, batch)
		returned <- result{confirmed, err}
	}()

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

	// The caller goes on with other messages. A record of the batch that
	// ran out of time, still in the client, would be written with them.
	next := []Message{message(6), message(7)}
	if confirmed, err := producer.Send(ctx, next); err != nil || confirmed != len(next) {
		t.Fatalf("the next Send = %d, %v; want %d, nil", confirmed, err, len(next))
	}
	var seqs []int
	for _, record := range readAll(ctx, t, topic, int(recordsIn(ctx, t, topic))) {
		var i item
		if err := decode(record.Value, &i); err != nil {
			t.Fatalf("offset %d: %v", record.Offset, err)
		}
		seqs = append(seqs, i.seq)
	}
	if len(seqs) != 3 || seqs[0] != 0 || seqs[1] != 6 || seqs[2] != 7 {
		t.Errorf("the topic holds the messages %v, want 0, 6 and 7: nothing of the Send that ran out of time", seqs)
	}
}
