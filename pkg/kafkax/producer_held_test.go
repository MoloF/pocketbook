package kafkax

import (
	"crypto/rand"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// heldFor is how long Send is held between two messages when nothing fails
// meanwhile: a hundred times the linger of the client, after which the
// client sends what it was given.
const heldFor = time.Second

// gate is the partitioner of the producer with a stop in it: the goroutine
// that hands the held message to the client stands there until the test lets
// it go. The client asks the partitioner on the goroutine of the caller once
// it knows the topic, so this holds Send itself, between two messages of its
// batch, the way a goroutine that is not scheduled for a while is held.
type gate struct {
	kgo.Partitioner
	held    []byte // the value of the message to stand at
	holding chan struct{}
	release chan struct{}
	once    sync.Once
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

// What Send promises the outbox, at the moment
// TestSendFailureInTheMiddleStopsThePartition leaves to chance: the broker
// refuses a part of the batch while Send has not yet handed the rest of it
// to the client. The client fails what it holds for the partition when a
// batch fails; a message it is given after that is a new one to it.
//
// Whatever the moment, nothing after the message that failed may be written:
// the relay sends again from the first message that is not confirmed, and a
// later event of a key that is already in the topic would then lie ahead of
// an earlier one.
func TestSendHeldInTheMiddleWritesNothingAfterTheFailure(t *testing.T) {
	const failing = 2 // the place, from zero, of the message the topic refuses

	tests := []struct {
		name string
		// holdAt is the place, from zero, of the message of the batch that
		// Send is held at before it hands it to the client.
		holdAt int
	}{
		{name: "held before the message that fails", holdAt: failing},
		{name: "held after the message that fails", holdAt: failing + 1},
		{name: "held at the last message", holdAt: failing + 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			topic := theStand.NewTopic(ctx, t, 1)
			limit := "2000"
			if _, err := admin(t).AlterTopicConfigs(ctx, []kadm.AlterConfig{
				{Op: kadm.SetConfig, Name: "max.message.bytes", Value: &limit},
			}, topic); err != nil {
				t.Fatalf("limit the size of a message in %s: %v", topic, err)
			}

			const key = "player-1"
			message := func(seq int) Message {
				return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
			}
			// Random bytes: a batch that compressed below the limit would pass.
			large := func() Message {
				payload := make([]byte, 8000)
				if _, err := rand.Read(payload); err != nil {
					t.Fatal(err)
				}
				return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: payload}
			}
			batch := []Message{message(1), message(2), large(), message(4), message(5)}

			held := &gate{
				Partitioner: kgo.StickyKeyPartitioner(nil),
				held:        batch[tt.holdAt].Payload,
				holding:     make(chan struct{}),
				release:     make(chan struct{}),
			}
			failures := failedRecords{failed: make(chan struct{}, 1)}
			producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)},
				kgo.RecordPartitioner(held), kgo.WithHooks(failures))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(producer.Close)

			// The client learns the topic, as the client of a relay that has
			// sent before knows it, and the limit of the topic is seen to be
			// in force.
			if confirmed, err := producer.Send(ctx, []Message{message(0)}); err != nil || confirmed != 1 {
				t.Fatalf("the first Send = %d, %v; want 1, nil", confirmed, err)
			}
			if _, err := producer.Send(ctx, []Message{large()}); !errors.Is(err, kerr.MessageTooLarge) {
				t.Fatalf("Send of a message over the limit of the topic = %v, want the error of the broker", err)
			}
			select {
			case <-failures.failed:
			default:
			}
			before := recordsIn(ctx, t, topic)

			type result struct {
				confirmed int
				err       error
			}
			returned := make(chan result, 1)
			go func() {
				confirmed, err := producer.Send(ctx, batch)
				returned <- result{confirmed, err}
			}()

			receive(t, held.holding, "Send to reach the message it is held at")
			// Send stands between two messages of its batch. If the client
			// sends what it has and the broker refuses it, that is the
			// moment the test is after. If nothing fails there is no event
			// to wait for, only time.
			select {
			case <-failures.failed:
			case <-time.After(heldFor):
			}
			close(held.release)
			got := receive(t, returned, "Send to return")

			if !errors.Is(got.err, kerr.MessageTooLarge) {
				t.Fatalf("Send = %d, %v; want the error of the broker about the message that is too large", got.confirmed, got.err)
			}
			if got.confirmed > failing {
				t.Fatalf("Send confirmed %d messages, want at most the %d before the one that failed", got.confirmed, failing)
			}
			if written := recordsIn(ctx, t, topic) - before; written != int64(got.confirmed) {
				t.Errorf("the topic holds %d records of the batch, Send confirmed %d: a message was written after the one that failed, or a confirmed one was not",
					written, got.confirmed)
			}

			// The caller sends again from the first unconfirmed message,
			// here without the one no topic will take.
			var again []Message
			for n := got.confirmed; n < len(batch); n++ {
				if n != failing {
					again = append(again, batch[n])
				}
			}
			if n, err := producer.Send(ctx, again); err != nil || n != len(again) {
				t.Fatalf("the second Send = %d, %v; want %d, nil", n, err, len(again))
			}

			// A message may lie in the topic twice. Its first copy must not
			// lie ahead of the first copy of an earlier message of the key.
			var firstCopies []int
			records := readAll(ctx, t, topic, int(recordsIn(ctx, t, topic)))
			for _, record := range records[before:] {
				var i item
				if err := decode(record.Value, &i); err != nil {
					t.Fatalf("offset %d: %v", record.Offset, err)
				}
				if !slices.Contains(firstCopies, i.seq) {
					firstCopies = append(firstCopies, i.seq)
				}
			}
			if want := []int{1, 2, 4, 5}; !slices.Equal(firstCopies, want) {
				t.Errorf("the messages of the key lie in the topic in the order %v, by their first copies; want %v", firstCopies, want)
			}
		})
	}
}
