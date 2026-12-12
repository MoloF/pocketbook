package kafkax

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// handled is the outcome of one message in the tests of this file.
type handled struct {
	item item
	// deadLettered: the message was written to the dead-letter topic;
	// otherwise its handler succeeded.
	deadLettered bool
}

// reportDeadLetters makes the consumer tell the test of every write to a
// dead-letter topic that succeeded. The write itself is the one the consumer
// does without the test.
func reportDeadLetters(r *running, outcomes chan<- handled) {
	r.consumer.sendToDLQ = func(ctx context.Context, record *kgo.Record) error {
		if _, err := produce(ctx, r.consumer.client, []*kgo.Record{record}); err != nil {
			return err
		}
		outcomes <- handled{item: item{key: string(record.Key)}, deadLettered: true}
		return nil
	}
}

// What the consumer does with a message its handler cannot process.
//
// A temporary error is tried again in place until the handler succeeds, and
// the later messages of the key wait for it. A permanent error, a message
// without the event-type header and a value that cannot be decoded go to the
// dead-letter topic with the reason and the headers they came with. An event
// no handler is registered for is skipped. In every case the offset moves
// on.
func TestHandlerErrors(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 1)
	cfg := testConfig(t, topic)
	// Short: one handler below waits for its deadline.
	cfg.HandlerTimeout = 100 * time.Millisecond

	const sentTrace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	var (
		flaky     = item{"flaky", 1}     // fails twice, then succeeds
		broken    = item{"broken", 1}    // can never be processed
		panicking = item{"panicking", 1} // its handler panics once
		slow      = item{"slow", 1}      // its handler runs out of time once
		noType    = item{"no-type", 1}   // has no event-type header
		garbage   = "garbage"            // the key of a value that is no event
		unknown   = "unknown"            // the key of an event with no handler
	)
	unknownEvent, err := proto.Marshal(wrapperspb.Bool(true))
	if err != nil {
		t.Fatal(err)
	}
	brokenRecord := eventRecord(t, topic, 0, broken)
	brokenRecord.Headers = append(brokenRecord.Headers, kgo.RecordHeader{Key: HeaderTraceParent, Value: []byte(sentTrace)})
	records := []*kgo.Record{
		eventRecord(t, topic, 0, flaky),
		eventRecord(t, topic, 0, item{"flaky", 2}),
		eventRecord(t, topic, 0, item{"flaky", 3}),
		brokenRecord,
		eventRecord(t, topic, 0, item{"broken", 2}),
		{Topic: topic, Key: []byte(noType.key), Value: event(t, noType)},
		{Topic: topic, Key: []byte(garbage), Value: []byte{0xff},
			Headers: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(stringEvent)}}},
		{Topic: topic, Key: []byte(unknown), Value: unknownEvent,
			Headers: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(unhandledEvent)}}},
		// The same worker has passed the event it does not know by the
		// time it processes this one.
		eventRecord(t, topic, 0, item{unknown, 2}),
		eventRecord(t, topic, 0, panicking),
		eventRecord(t, topic, 0, slow),
	}
	newWriter(t).write(ctx, t, records...)
	// Seven messages succeed and three are dead-lettered; the skipped one
	// has no outcome to wait for.
	const wantOutcomes = 10

	var (
		mu       sync.Mutex
		attempts = map[item]int{}
		// hadDeadline: the attempt of the slow message that ran out of
		// time was given a deadline.
		hadDeadline bool
		// brokenTrace is the trace the handler of the broken message saw.
		brokenTrace string
	)
	outcomes := make(chan handled, 2*wantOutcomes)
	consumer := prepare(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		mu.Lock()
		attempts[i]++
		attempt := attempts[i]
		mu.Unlock()

		switch {
		case i == flaky && attempt <= 2:
			return errors.New("the database is away")
		case i == broken:
			mu.Lock()
			brokenTrace = trace.SpanContextFromContext(ctx).TraceID().String()
			mu.Unlock()
			return Permanent(errors.New("stake is negative"))
		case i == panicking && attempt == 1:
			panic("nil map")
		case i == slow && attempt == 1:
			_, has := ctx.Deadline()
			mu.Lock()
			hadDeadline = has
			mu.Unlock()
			<-ctx.Done()
			return ctx.Err()
		}
		outcomes <- handled{item: i}
		return nil
	})
	reportDeadLetters(consumer, outcomes)
	consumer.run(t)

	var succeeded []item
	deadLettered := map[string]bool{}
	for range wantOutcomes {
		outcome := receive(t, outcomes, "the outcome of every message")
		if outcome.deadLettered {
			deadLettered[outcome.item.key] = true
		} else {
			succeeded = append(succeeded, outcome.item)
		}
	}
	consumer.stop(t)

	t.Run("a temporary error is tried again in place", func(t *testing.T) {
		mu.Lock()
		defer mu.Unlock()
		if attempts[flaky] != 3 {
			t.Errorf("the handler of %s was called %d times, want 3: two failures and a success", flaky, attempts[flaky])
		}
		// The order of the key is whole: its messages succeeded one after
		// another, the first one first.
		var ofTheKey []int
		for _, i := range succeeded {
			if i.key == flaky.key {
				ofTheKey = append(ofTheKey, i.seq)
			}
		}
		if len(ofTheKey) != 3 || ofTheKey[0] != 1 || ofTheKey[1] != 2 || ofTheKey[2] != 3 {
			t.Errorf("the messages of the key %s succeeded in the order %v, want [1 2 3]", flaky.key, ofTheKey)
		}
		if deadLettered[flaky.key] {
			t.Errorf("%s went to the dead-letter topic: its error was temporary", flaky)
		}
	})
	t.Run("a panic and a deadline are temporary errors", func(t *testing.T) {
		mu.Lock()
		defer mu.Unlock()
		for _, i := range []item{panicking, slow} {
			if attempts[i] != 2 {
				t.Errorf("the handler of %s was called %d times, want 2", i, attempts[i])
			}
			if deadLettered[i.key] {
				t.Errorf("%s went to the dead-letter topic", i)
			}
		}
		if !hadDeadline {
			t.Error("the attempt of a handler had no deadline")
		}
		if log := consumer.log.String(); !strings.Contains(log, "kafka handler panicked") || !strings.Contains(log, "nil map") {
			t.Errorf("the log does not tell of the panic of the handler:\n%s", log)
		}
	})
	t.Run("what cannot be processed goes to the dead-letter topic", func(t *testing.T) {
		mu.Lock()
		if attempts[broken] != 1 {
			t.Errorf("the handler of %s was called %d times, want once: no retry fixes a permanent error", broken, attempts[broken])
		}
		if brokenTrace != "0af7651916cd43dd8448eb211c80319c" {
			t.Errorf("the handler saw the trace %s, want the one of the traceparent header", brokenTrace)
		}
		mu.Unlock()

		if got := recordsIn(ctx, t, topic+DLQSuffix); got != 3 {
			t.Fatalf("the dead-letter topic holds %d messages, want 3; dead-lettered keys: %v", got, deadLettered)
		}
		byKey := map[string]*kgo.Record{}
		for _, record := range readAll(ctx, t, topic+DLQSuffix, 3) {
			byKey[string(record.Key)] = record
		}

		tests := []struct {
			key string
			// wantValue is the value the message came with.
			wantValue []byte
			// wantReason is what the reason starts with.
			wantReason string
			// wantOffset is where the message lay in its topic.
			wantOffset string
			// wantHeaders are the headers the message came with.
			wantHeaders map[string]string
		}{
			{
				key:         broken.key,
				wantValue:   event(t, broken),
				wantReason:  "stake is negative",
				wantOffset:  "3",
				wantHeaders: map[string]string{HeaderEventType: stringEvent, HeaderTraceParent: sentTrace},
			},
			{
				key:        noType.key,
				wantValue:  event(t, noType),
				wantReason: "the message has no event-type header",
				wantOffset: "5",
			},
			{
				key:         garbage,
				wantValue:   []byte{0xff},
				wantReason:  "decode " + stringEvent,
				wantOffset:  "6",
				wantHeaders: map[string]string{HeaderEventType: stringEvent},
			},
		}
		for _, tt := range tests {
			record := byKey[tt.key]
			if record == nil {
				t.Errorf("the dead-letter topic has no message of the key %s", tt.key)
				continue
			}
			if string(record.Value) != string(tt.wantValue) {
				t.Errorf("key %s: the value is %q, want it as it came, %q", tt.key, record.Value, tt.wantValue)
			}
			if reason := header(record, HeaderDLQReason); !strings.HasPrefix(reason, tt.wantReason) {
				t.Errorf("key %s: the reason is %q, want it to start with %q", tt.key, reason, tt.wantReason)
			}
			// Where it came from, for a replay: the group that could not
			// process it, the partition and the offset in its topic.
			for name, want := range map[string]string{HeaderDLQGroup: cfg.Group, HeaderDLQPartition: "0", HeaderDLQOffset: tt.wantOffset} {
				if got := header(record, name); got != want {
					t.Errorf("key %s: header %s = %q, want %q", tt.key, name, got, want)
				}
			}
			// The headers it came with and the four of the dead-letter
			// topic, nothing else.
			if len(record.Headers) != len(tt.wantHeaders)+4 {
				t.Errorf("key %s: headers %v, want %v, the reason, the group, the partition and the offset", tt.key, record.Headers, tt.wantHeaders)
			}
			for name, want := range tt.wantHeaders {
				if got := header(record, name); got != want {
					t.Errorf("key %s: header %s = %q, want %q", tt.key, name, got, want)
				}
			}
		}

		if got, _ := consumer.metric(t, "dlq_messages_total", map[string]string{"topic": topic}); got != 3 {
			t.Errorf("dlq_messages_total = %v, want 3", got)
		}
	})
	t.Run("an event without a handler is skipped", func(t *testing.T) {
		if deadLettered[unknown] {
			t.Error("the event went to the dead-letter topic")
		}
		// Its key went on: the message after it was processed.
		processedAfter := false
		for _, i := range succeeded {
			processedAfter = processedAfter || i == item{unknown, 2}
		}
		if !processedAfter {
			t.Errorf("the message after the skipped event was not processed: %v", succeeded)
		}
	})
	t.Run("the offset moves on", func(t *testing.T) {
		committed, _ := committedOffset(ctx, t, cfg.Group, topic, 0)
		if committed != int64(len(records)) {
			t.Errorf("the committed offset is %d, want %d: past every message, the skipped and the dead-lettered too", committed, len(records))
		}
	})
}

// A write to a dead-letter topic has a time of its own, not the time of a
// handler. A handler here has a millisecond, which no write to Kafka fits
// into: under that deadline every write would be cut off with its request on
// the way and tried again, and the topic would fill with copies of a message
// that is never reported as written. With its own time the message lands
// there once, at the first attempt.
func TestDeadLetterWriteHasATimeOfItsOwn(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 1)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = time.Millisecond

	broken := item{"broken", 1}
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, broken))

	outcomes := make(chan handled, 4)
	consumer := prepare(t, cfg, func(context.Context, *wrapperspb.StringValue) error {
		return Permanent(errors.New("stake is negative"))
	})
	reportDeadLetters(consumer, outcomes)
	consumer.run(t)

	if outcome := receive(t, outcomes, "the message to be written to the dead-letter topic"); !outcome.deadLettered {
		t.Errorf("the outcome is %+v, want the write to the dead-letter topic", outcome)
	}
	consumer.stop(t)

	if got := recordsIn(ctx, t, topic+DLQSuffix); got != 1 {
		t.Errorf("the dead-letter topic holds %d messages, want 1", got)
	}
	if log := consumer.log.String(); strings.Contains(log, "write to "+topic+DLQSuffix) {
		t.Errorf("the log tells of a write to the dead-letter topic that failed:\n%s", log)
	}
}

// A message that could not be written to the dead-letter topic is not
// dropped: the write is tried again, the handler is not called again, and
// the next message of the key waits.
func TestDeadLetterWriteThatFailsKeepsTheMessage(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 1)
	cfg := testConfig(t, topic)

	broken, next := item{"player-1", 1}, item{"player-1", 2}
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, broken), eventRecord(t, topic, 0, next))

	var (
		mu       sync.Mutex
		attempts = map[item]int{}
		writes   int
	)
	outcomes := make(chan handled, 4)
	consumer := prepare(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		mu.Lock()
		attempts[i]++
		mu.Unlock()
		if i == broken {
			return Permanent(errors.New("stake is negative"))
		}
		outcomes <- handled{item: i}
		return nil
	})
	// The first two writes to the dead-letter topic fail.
	consumer.consumer.sendToDLQ = func(ctx context.Context, record *kgo.Record) error {
		mu.Lock()
		writes++
		failing := writes <= 2
		mu.Unlock()
		if failing {
			return errors.New("the broker is away")
		}
		if _, err := produce(ctx, consumer.consumer.client, []*kgo.Record{record}); err != nil {
			return err
		}
		outcomes <- handled{item: broken, deadLettered: true}
		return nil
	}
	consumer.run(t)

	if first := receive(t, outcomes, "the dead-letter write to succeed"); !first.deadLettered {
		t.Errorf("%s was processed before the message before it was in the dead-letter topic", first.item)
	}
	if second := receive(t, outcomes, "the next message of the key"); second.item != next || second.deadLettered {
		t.Errorf("the second outcome is %+v, want the success of %s", second, next)
	}
	consumer.stop(t)

	mu.Lock()
	defer mu.Unlock()
	if writes != 3 {
		t.Errorf("%d writes to the dead-letter topic, want 3: two that failed and one that did not", writes)
	}
	if attempts[broken] != 1 {
		t.Errorf("the handler of %s was called %d times, want once", broken, attempts[broken])
	}
	if got := recordsIn(ctx, t, topic+DLQSuffix); got != 1 {
		t.Errorf("the dead-letter topic holds %d messages, want 1", got)
	}
	if got, _ := consumer.metric(t, "dlq_messages_total", map[string]string{"topic": topic}); got != 1 {
		t.Errorf("dlq_messages_total = %v, want 1: a write that failed is not counted", got)
	}
	if log := consumer.log.String(); !strings.Contains(log, "write to "+topic+DLQSuffix) {
		t.Errorf("the log does not tell of the failed writes:\n%s", log)
	}
}
