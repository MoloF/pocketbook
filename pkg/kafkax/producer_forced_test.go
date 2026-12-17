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
// timeout and a mark, and its lease and its watchdog are set by the two.
//
// The client of the test is the one of the producer without the option that
// lets a deadline end a request on its way. The answer to its batch is lost,
// so it holds the batch until the request times out, two seconds here, far
// past the deadline of the Send. After that the caller sends on, and what
// Send confirms has to be in the topic, behind the batch the broker wrote
// and never answered for: the client must not use the sequence numbers of
// that batch again.
func TestSendIsBackByItsDeadlineWhenTheClientCannotLetGo(t *testing.T) {
	const (
		deadline = 300 * time.Millisecond
		// The request of the batch ends, unanswered, after the two of these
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
	messages := func(seqs ...int) []Message {
		batch := make([]Message, len(seqs))
		for n, seq := range seqs {
			batch[n] = Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
		}
		return batch
	}

	deaf := make(chan struct{})
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ManualFlushing(),
		deafenedBy(deaf),
		kgo.ProduceRequestTimeout(produceTimeout),
		kgo.RequestTimeoutOverhead(overhead),
	)
	if err != nil {
		t.Fatal(err)
	}
	producer := &Producer{client: client, sending: NewTurns(1)}
	t.Cleanup(producer.Close)

	if confirmed, err := producer.Send(ctx, messages(0)); err != nil || confirmed != 1 {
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
	go func() {
		confirmed, err := producer.Send(sendCtx, messages(1, 2))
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
		confirmed, err := producer.Send(ctx, messages(seqs...))
		if err != nil || confirmed != len(seqs) {
			t.Fatalf("Send of the messages %v after the lost answer = %d, %v; want %d, nil", seqs, confirmed, err, len(seqs))
		}
	}

	var got []int
	for _, record := range readAll(ctx, t, topic, int(recordsIn(ctx, t, topic))) {
		var i item
		if err := decode(record.Value, &i); err != nil {
			t.Fatalf("offset %d: %v", record.Offset, err)
		}
		got = append(got, i.seq)
	}
	if want := []int{0, 1, 2, 1, 2, 3, 4}; !slices.Equal(got, want) {
		t.Errorf("the topic holds the messages %v, want %v: Send confirmed a message the broker did not write, or one was written out of its turn", got, want)
	}
}

// A Send waits for the Send before it no longer than its own context lets
// it, and a worker of the consumer does not stand behind the dead-letter
// write of another worker once its partition is taken away.
func TestAWriteWaitsForItsTurnNoLongerThanItsContext(t *testing.T) {
	const deadline = 100 * time.Millisecond

	// held returns a client that knows the topic and whose next write of
	// the payload given stands in the partitioner until the gate is opened.
	held := func(ctx context.Context, t *testing.T, topic string, payload []byte) (*Producer, *gate) {
		t.Helper()
		g := &gate{
			Partitioner: kgo.StickyKeyPartitioner(nil),
			held:        payload,
			holding:     make(chan struct{}),
			release:     make(chan struct{}),
		}
		producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, kgo.RecordPartitioner(g))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(producer.Close)
		// The client learns the topic: from then on it asks the partitioner
		// on the goroutine of the caller, which is where the gate holds it.
		first := []Message{{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 0})}}
		if confirmed, err := producer.Send(ctx, first); err != nil || confirmed != 1 {
			t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
		}
		return producer, g
	}

	t.Run("a Send behind another Send", func(t *testing.T) {
		ctx := testContext(t)
		topic := theStand.NewTopic(ctx, t, 1)
		message := func(seq int) Message {
			return Message{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", seq})}
		}
		producer, gate := held(ctx, t, topic, message(1).Payload)

		type result struct {
			confirmed int
			err       error
		}
		first := make(chan result, 1)
		go func() {
			confirmed, err := producer.Send(ctx, []Message{message(1)})
			first <- result{confirmed, err}
		}()
		receive(t, gate.holding, "the first Send to be held with the turn its own")

		waiting, cancel := context.WithTimeout(ctx, deadline)
		defer cancel()
		second := make(chan result, 1)
		go func() {
			confirmed, err := producer.Send(waiting, []Message{message(2)})
			second <- result{confirmed, err}
		}()
		// The first Send is still held: the second one comes back by itself.
		got := receive(t, second, "the Send that waits to give up at its deadline")
		if !errors.Is(got.err, context.DeadlineExceeded) || got.confirmed != 0 {
			t.Errorf("the Send that waited = %d, %v; want 0 and the deadline", got.confirmed, got.err)
		}

		close(gate.release)
		if got := receive(t, first, "the first Send to end"); got.err != nil || got.confirmed != 1 {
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
		producer, gate := held(ctx, t, topic, record(1).Value)
		write := deadLetterWriter(producer.client)

		first := make(chan error, 1)
		go func() { first <- write(ctx, record(1)) }()
		receive(t, gate.holding, "the first write to be held with the turn its own")

		// The partition of the second worker is taken away while it waits.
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
