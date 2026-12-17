package kafkax

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// heldFor is how long Send is held between two messages when nothing fails
// meanwhile: a hundred times the client's linger, after which the client
// sends what it was given.
const heldFor = time.Second

// gate is the producer's partitioner with a stop in it: the goroutine that
// hands the held message to the client stands there until the test lets it
// go. Once the client knows the topic it asks the partitioner on the
// caller's goroutine, so this holds Send itself between two messages of its
// batch, as a goroutine that is not scheduled for a while is held.
type gate struct {
	kgo.Partitioner
	held    []byte // the value of the message to stand at
	holding chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGate(held []byte) *gate {
	return &gate{
		Partitioner: kgo.StickyKeyPartitioner(nil),
		held:        held,
		holding:     make(chan struct{}),
		release:     make(chan struct{}),
	}
}

func (g *gate) ForTopic(topic string) kgo.TopicPartitioner {
	return gatedTopic{TopicPartitioner: g.Partitioner.ForTopic(topic), gate: g}
}

type gatedTopic struct {
	kgo.TopicPartitioner
	gate *gate
}

func (p gatedTopic) Partition(record *kgo.Record, n int) int {
	if slices.Equal(record.Value, p.gate.held) {
		p.gate.once.Do(func() { close(p.gate.holding) })
		<-p.gate.release
	}
	return p.TopicPartitioner.Partition(record, n)
}

// failedRecords tells the test that the client has failed a record.
type failedRecords struct {
	failed chan struct{}
}

func (f failedRecords) OnProduceRecordUnbuffered(_ *kgo.Record, err error) {
	if err != nil {
		select {
		case f.failed <- struct{}{}:
		default:
		}
	}
}

// sendResult is what a Send returned.
type sendResult struct {
	confirmed int
	err       error
}

// sendAsync runs Send on a goroutine of its own.
func sendAsync(ctx context.Context, producer *Producer, batch []Message) <-chan sendResult {
	returned := make(chan sendResult, 1)
	go func() {
		confirmed, err := producer.Send(ctx, batch)
		returned <- sendResult{confirmed, err}
	}()
	return returned
}

// randomMessage is a message of the key with size random bytes as its
// payload, which no compression makes smaller.
func randomMessage(t *testing.T, topic, key string, size int) Message {
	t.Helper()
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: payload}
}

// heldFailing is the place, from zero, of the message the topic refuses.
const heldFailing = 2

// What Send promises the outbox at the moment TestSend_failureMidBatch leaves
// to chance: the broker refuses part of the batch while Send has not yet
// handed the rest to the client. The client fails what it holds for the
// partition when a batch fails; a message it is given after that is a new
// one to it.
//
// Whatever the moment, nothing after the failed message may be written: the
// relay sends again from the first unconfirmed message, and a key's later
// event already in the topic would then lie ahead of an earlier one.
func TestSend_heldMidBatch(t *testing.T) {
	tests := []struct {
		name string
		// holdAt is the place, from zero, of the batch's message that Send
		// is held at before it hands it to the client.
		holdAt int
	}{
		{name: "held before the message that fails", holdAt: heldFailing},
		{name: "held after the message that fails", holdAt: heldFailing + 1},
		{name: "held at the last message", holdAt: heldFailing + 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { sendHeldAt(t, tt.holdAt) })
	}
}

func sendHeldAt(t *testing.T, holdAt int) {
	ctx := testContext(t)
	// The limit is the topic's from the start: set on a topic that exists,
	// it holds only once the broker has applied it.
	topic := theStand.NewTopicWith(ctx, t, 1, map[string]string{"max.message.bytes": "2000"})

	const key = "player-1"
	batch := messagesOf(t, topic, key, 1, 2, 3, 4, 5)
	// Random bytes: a batch that compressed below the limit would pass.
	batch[heldFailing] = randomMessage(t, topic, key, 8000)

	held := newGate(batch[holdAt].Payload)
	failures := failedRecords{failed: make(chan struct{}, 1)}
	producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)},
		kgo.RecordPartitioner(held), kgo.WithHooks(failures))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	before := knowTopicLimit(ctx, t, producer, topic, key, failures)

	returned := sendAsync(ctx, producer, batch)
	receive(t, held.holding, "Send to reach the message it is held at")
	// Send stands between two messages of its batch. If the client sends
	// what it has and the broker refuses it, that is the moment the test is
	// after. If nothing fails there is no event to wait for, only time.
	select {
	case <-failures.failed:
	case <-time.After(heldFor):
	}
	close(held.release)
	got := receive(t, returned, "Send to return")

	if !errors.Is(got.err, kerr.MessageTooLarge) {
		t.Fatalf("Send = %d, %v; want the error of the broker about the message that is too large", got.confirmed, got.err)
	}
	if got.confirmed > heldFailing {
		t.Fatalf("Send confirmed %d messages, want at most the %d before the one that failed", got.confirmed, heldFailing)
	}
	if written := recordsIn(ctx, t, topic) - before; written != int64(got.confirmed) {
		t.Errorf("the topic holds %d records of the batch, Send confirmed %d: a message was written after the one that failed, or a confirmed one was not",
			written, got.confirmed)
	}

	// The caller sends again from the first unconfirmed message, here
	// without the one no topic will take.
	var again []Message
	for n := got.confirmed; n < len(batch); n++ {
		if n != heldFailing {
			again = append(again, batch[n])
		}
	}
	if n, err := producer.Send(ctx, again); err != nil || n != len(again) {
		t.Fatalf("the second Send = %d, %v; want %d, nil", n, err, len(again))
	}

	// A message may lie in the topic twice, but its first copy must not lie
	// ahead of an earlier message's first copy.
	if got, want := firstCopies(seqsIn(ctx, t, topic)[before:]), []int{1, 2, 4, 5}; !slices.Equal(got, want) {
		t.Errorf("the messages of the key lie in the topic in the order %v, by their first copies; want %v", got, want)
	}
}

// knowTopicLimit makes the client learn the topic, as a relay's client that
// has sent before knows it, and sees the topic's limit in force. It returns
// how many records the topic holds then.
func knowTopicLimit(ctx context.Context, t *testing.T, producer *Producer, topic, key string, failures failedRecords) int64 {
	t.Helper()
	if confirmed, err := producer.Send(ctx, messagesOf(t, topic, key, 0)); err != nil || confirmed != 1 {
		t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
	}
	if _, err := producer.Send(ctx, []Message{randomMessage(t, topic, key, 8000)}); !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("Send of a message over the limit of the topic = %v, want the error of the broker", err)
	}
	select {
	case <-failures.failed:
	default:
	}
	return recordsIn(ctx, t, topic)
}

// firstCopies returns the numbers in the order of their first appearance.
func firstCopies(seqs []int) []int {
	var first []int
	for _, seq := range seqs {
		if !slices.Contains(first, seq) {
			first = append(first, seq)
		}
	}
	return first
}
