package kafkax

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Send is back by its deadline also when the client cannot let go of a batch
// in the time kept for that: the records are then taken from the client by
// force. A relay counts on it: its turn is a send within the iteration
// timeout and a mark, and the two set its lease and its watchdog.
//
// The test's client is a stubborn one. The answer to its batch is lost, so
// it holds the batch until the request times out, two seconds here, far past
// the Send's deadline. After that the caller sends on, and what Send
// confirms has to be in the topic, behind the batch the broker wrote and
// never answered for: the client must not reuse that batch's sequence
// numbers.
func TestSend_clientCannotLetGo(t *testing.T) {
	const (
		deadline = 300 * time.Millisecond
		// The batch's request ends, unanswered, after the two of these
		// together.
		produceTimeout = time.Second
		overhead       = time.Second
		// Past the deadline and well short of the two seconds a Send would
		// take if it waited for the client.
		late = deadline + 700*time.Millisecond
	)
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	const key = "player-1"

	deaf := make(chan struct{})
	producer := stubbornProducer(t, deafenedBy(deaf), kgo.ProduceRequestTimeout(produceTimeout), kgo.RequestTimeoutOverhead(overhead))
	t.Cleanup(producer.Close)

	if confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, 0)); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}

	close(deaf)
	sendCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	type result struct {
		confirmed int
		err       error
		took      time.Duration
	}
	returned := make(chan result, 1)
	started := time.Now()
	batch := messagesOf(t, topic, key, 1, 2)
	go func() {
		confirmed, err := producer.Send(sendCtx, batch)
		returned <- result{confirmed, err, time.Since(started)}
	}()
	// A Send that waits for this client would wait for ever: the test must
	// not wait with it.
	lost := receive(t, returned, "the Send whose answer is lost to return")
	if !errors.Is(lost.err, context.DeadlineExceeded) || lost.confirmed != 0 {
		t.Fatalf("the Send whose answer is lost = %d, %v; want 0 and the deadline", lost.confirmed, lost.err)
	}
	if lost.took > late {
		t.Errorf("Send returned after %s, its deadline was %s: it waited for a client that does not let go", lost.took, deadline)
	}
	// The broker was asked and did write: what was lost is the answer.
	if got := recordsIn(ctx, t, topic); got != 3 {
		t.Fatalf("the topic holds %d records after the Send that ran out of time, want 3: the test did not lose an answer, it lost the request", got)
	}

	// The relay sends again: the head alone, then the rest with what came
	// meanwhile.
	for _, seqs := range [][]int{{1}, {2, 3, 4}} {
		confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, seqs...))
		if err != nil || confirmed != len(seqs) {
			t.Fatalf("Send of the messages %v after the lost answer = %d, %v; want %d, nil", seqs, confirmed, err, len(seqs))
		}
	}

	if got, want := seqsIn(ctx, t, topic), []int{0, 1, 2, 1, 2, 3, 4}; !slices.Equal(got, want) {
		t.Errorf("the topic holds the messages %v, want %v: Send confirmed a message the broker did not write, or one was written out of its turn", got, want)
	}
}

// heldProducer returns a producer whose client knows the topic and whose
// next write of payload stands in the partitioner until the gate opens.
func heldProducer(ctx context.Context, t *testing.T, topic string, payload []byte) (*Producer, *gate) {
	t.Helper()
	g := newGate(payload)
	producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, kgo.RecordPartitioner(g))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	// The client learns the topic: from then on it asks the partitioner on
	// the caller's goroutine, which is where the gate holds it.
	if confirmed, err := producer.Send(ctx, []Message{testMessage(t, topic, item{"player-1", 0})}); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}
	return producer, g
}

// A Send waits for the Send before it no longer than its own context lets
// it, and a consumer's worker does not stand behind another worker's
// dead-letter write once its partition is revoked.
func TestTurns_writers(t *testing.T) {
	const deadline = 100 * time.Millisecond

	t.Run("a Send behind another Send", func(t *testing.T) {
		ctx := testContext(t)
		topic := theStand.NewTopic(ctx, t, 1)
		first, second := testMessage(t, topic, item{"player-1", 1}), testMessage(t, topic, item{"player-1", 2})
		producer, gate := heldProducer(ctx, t, topic, first.Payload)

		firstSent := sendAsync(ctx, producer, []Message{first})
		receive(t, gate.holding, "the first Send to be held with the turn its own")

		waiting, cancel := context.WithTimeout(ctx, deadline)
		defer cancel()
		secondSent := sendAsync(waiting, producer, []Message{second})
		// The first Send is still held: the second one comes back by itself.
		got := receive(t, secondSent, "the Send that waits to give up at its deadline")
		if !errors.Is(got.err, context.DeadlineExceeded) || got.confirmed != 0 {
			t.Errorf("the Send that waited = %d, %v; want 0 and the deadline", got.confirmed, got.err)
		}

		close(gate.release)
		if got := receive(t, firstSent, "the first Send to end"); got.err != nil || got.confirmed != 1 {
			t.Errorf("the first Send = %d, %v; want 1, nil", got.confirmed, got.err)
		}
		// The Send that gave up handed nothing to the client.
		if got := recordsIn(ctx, t, topic); got != 2 {
			t.Errorf("the topic holds %d records, want the 2 of the Sends that went through", got)
		}
	})

	t.Run("a dead-letter write behind another one", func(t *testing.T) {
		ctx := testContext(t)
		topic := theStand.NewTopic(ctx, t, 1)
		record := func(seq int) *kgo.Record {
			return &kgo.Record{Topic: topic, Key: []byte("player-1"), Value: event(t, item{"player-1", seq})}
		}
		producer, gate := heldProducer(ctx, t, topic, record(1).Value)
		write := deadLetterWriter(producer.client)

		first := make(chan error, 1)
		go func() { first <- write(ctx, record(1)) }()
		receive(t, gate.holding, "the first write to be held with the turn its own")

		// The second worker's partition is revoked while it waits.
		revoked, revoke := context.WithCancel(ctx)
		second := make(chan error, 1)
		go func() { second <- write(revoked, record(2)) }()
		revoke()
		if err := receive(t, second, "the write that waits to give up when its context is cancelled"); !errors.Is(err, context.Canceled) {
			t.Errorf("the write that waited = %v, want the cancellation", err)
		}

		close(gate.release)
		if err := receive(t, first, "the first write to end"); err != nil {
			t.Errorf("the first write = %v, want nil", err)
		}
		if got := recordsIn(ctx, t, topic); got != 2 {
			t.Errorf("the topic holds %d records, want the 2 that were written", got)
		}
	})
}
