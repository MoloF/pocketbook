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

// handled is one message's outcome in this file's tests.
type handled struct {
	item item
	// deadLettered: the message was written to the dead-letter topic;
	// otherwise its handler succeeded.
	deadLettered bool
}

// reportDeadLetters makes the consumer tell the test of every successful
// dead-letter write, which is otherwise the consumer's own.
func reportDeadLetters(r *running, outcomes chan<- handled) {
	r.consumer.sendToDLQ = func(ctx context.Context, record *kgo.Record) error {
		if _, err := produce(ctx, r.consumer.client, []*kgo.Record{record}); err != nil {
			return err
		}
		outcomes <- handled{item: item{key: string(record.Key)}, deadLettered: true}
		return nil
	}
}

// The messages of TestConsumer_handlerErrors, one for each way a handler
// fails.
var (
	flakyItem     = item{"flaky", 1}     // fails twice, then succeeds
	brokenItem    = item{"broken", 1}    // can never be processed
	panickingItem = item{"panicking", 1} // its handler panics once
	slowItem      = item{"slow", 1}      // its handler runs out of time once
	noTypeItem    = item{"no-type", 1}   // has no event-type header
)

const (
	garbageKey = "garbage" // the key of a value that is no event
	unknownKey = "unknown" // the key of an event with no handler
	sentTrace  = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

	// Seven messages succeed and three are dead-lettered; the skipped one
	// has no outcome to wait for.
	handlerErrorOutcomes = 10
)

// handlerErrors is what the consumer of TestConsumer_handlerErrors went
// through: every handler attempt and every outcome.
type handlerErrors struct {
	cfg      ConsumerConfig
	topic    string
	records  []*kgo.Record
	consumer *running
	outcomes chan handled

	mu          sync.Mutex
	attempts    map[item]int
	hadDeadline bool   // the slow message's timed-out attempt had a deadline
	brokenTrace string // the trace the broken message's handler saw

	succeeded    []item
	deadLettered map[string]bool
}

// handlerErrorRecords returns the messages of TestConsumer_handlerErrors in
// the order they are written.
func handlerErrorRecords(t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	unknownEvent, err := proto.Marshal(wrapperspb.Bool(true))
	if err != nil {
		t.Fatal(err)
	}
	brokenRecord := eventRecord(t, topic, 0, brokenItem)
	brokenRecord.Headers = append(brokenRecord.Headers, kgo.RecordHeader{Key: HeaderTraceParent, Value: []byte(sentTrace)})
	return []*kgo.Record{
		eventRecord(t, topic, 0, flakyItem),
		eventRecord(t, topic, 0, item{"flaky", 2}),
		eventRecord(t, topic, 0, item{"flaky", 3}),
		brokenRecord,
		eventRecord(t, topic, 0, item{"broken", 2}),
		{Topic: topic, Key: []byte(noTypeItem.key), Value: event(t, noTypeItem)},
		{Topic: topic, Key: []byte(garbageKey), Value: []byte{0xff},
			Headers: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(stringEvent)}}},
		{Topic: topic, Key: []byte(unknownKey), Value: unknownEvent,
			Headers: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(unhandledEvent)}}},
		// The same worker has passed the event it does not know by the
		// time it processes this one.
		eventRecord(t, topic, 0, item{unknownKey, 2}),
		eventRecord(t, topic, 0, panickingItem),
		eventRecord(t, topic, 0, slowItem),
	}
}

// runHandlerErrors writes the messages, runs a consumer over them until
// every outcome is in, and stops it.
func runHandlerErrors(ctx context.Context, t *testing.T) *handlerErrors {
	t.Helper()
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 1)
	cfg := testConfig(t, topic)
	// Short: one handler below waits for its deadline.
	cfg.HandlerTimeout = 100 * time.Millisecond

	h := &handlerErrors{
		cfg:          cfg,
		topic:        topic,
		records:      handlerErrorRecords(t, topic),
		outcomes:     make(chan handled, 2*handlerErrorOutcomes),
		attempts:     map[item]int{},
		deadLettered: map[string]bool{},
	}
	newWriter(t).write(ctx, t, h.records...)

	h.consumer = prepare(t, cfg, h.handle)
	reportDeadLetters(h.consumer, h.outcomes)
	h.consumer.run(t)
	for range handlerErrorOutcomes {
		outcome := receive(t, h.outcomes, "the outcome of every message")
		if outcome.deadLettered {
			h.deadLettered[outcome.item.key] = true
		} else {
			h.succeeded = append(h.succeeded, outcome.item)
		}
	}
	h.consumer.stop(t)
	return h
}

// handle fails each message the way its item says.
func (h *handlerErrors) handle(ctx context.Context, e *wrapperspb.StringValue) error {
	i := itemOf(e)
	h.mu.Lock()
	h.attempts[i]++
	attempt := h.attempts[i]
	h.mu.Unlock()

	switch {
	case i == flakyItem && attempt <= 2:
		return errors.New("the database is away")
	case i == brokenItem:
		h.mu.Lock()
		h.brokenTrace = trace.SpanContextFromContext(ctx).TraceID().String()
		h.mu.Unlock()
		return Permanent(errors.New("stake is negative"))
	case i == panickingItem && attempt == 1:
		panic("nil map")
	case i == slowItem && attempt == 1:
		_, has := ctx.Deadline()
		h.mu.Lock()
		h.hadDeadline = has
		h.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	h.outcomes <- handled{item: i}
	return nil
}

// What the consumer does with a message its handler cannot process.
//
// A temporary error is retried in place until the handler succeeds, while
// the key's later messages wait. A permanent error, a message without the
// event-type header and an undecodable value go to the dead-letter topic
// with the reason and the headers they came with. An event with no handler
// is skipped. In every case the offset moves on.
func TestConsumer_handlerErrors(t *testing.T) {
	ctx := testContext(t)
	h := runHandlerErrors(ctx, t)

	t.Run("a temporary error is tried again in place", h.checkRetriedInPlace)
	t.Run("a panic and a deadline are temporary errors", h.checkPanicAndDeadline)
	t.Run("what cannot be processed goes to the dead-letter topic", func(t *testing.T) {
		h.checkDeadLetters(ctx, t)
	})
	t.Run("an event without a handler is skipped", h.checkSkipped)
	t.Run("the offset moves on", func(t *testing.T) {
		committed, _ := committedOffset(ctx, t, h.cfg.Group, h.topic, 0)
		if committed != int64(len(h.records)) {
			t.Errorf("the committed offset is %d, want %d: past every message, the skipped and the dead-lettered too", committed, len(h.records))
		}
	})
}

func (h *handlerErrors) checkRetriedInPlace(t *testing.T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.attempts[flakyItem] != 3 {
		t.Errorf("the handler of %s was called %d times, want 3: two failures and a success", flakyItem, h.attempts[flakyItem])
	}
	// The key's order is whole: its messages succeeded one after another,
	// the first one first.
	var ofTheKey []int
	for _, i := range h.succeeded {
		if i.key == flakyItem.key {
			ofTheKey = append(ofTheKey, i.seq)
		}
	}
	if len(ofTheKey) != 3 || ofTheKey[0] != 1 || ofTheKey[1] != 2 || ofTheKey[2] != 3 {
		t.Errorf("the messages of the key %s succeeded in the order %v, want [1 2 3]", flakyItem.key, ofTheKey)
	}
	if h.deadLettered[flakyItem.key] {
		t.Errorf("%s went to the dead-letter topic: its error was temporary", flakyItem)
	}
}

func (h *handlerErrors) checkPanicAndDeadline(t *testing.T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, i := range []item{panickingItem, slowItem} {
		if h.attempts[i] != 2 {
			t.Errorf("the handler of %s was called %d times, want 2", i, h.attempts[i])
		}
		if h.deadLettered[i.key] {
			t.Errorf("%s went to the dead-letter topic", i)
		}
	}
	if !h.hadDeadline {
		t.Error("the attempt of a handler had no deadline")
	}
	if log := h.consumer.log.String(); !strings.Contains(log, "kafka handler panicked") || !strings.Contains(log, "nil map") {
		t.Errorf("the log does not tell of the panic of the handler:\n%s", log)
	}
}

// deadLetterCase is what one dead-lettered message of
// TestConsumer_handlerErrors carries.
type deadLetterCase struct {
	key string
	// wantValue is the value the message came with.
	wantValue []byte
	// wantReason is what the reason starts with.
	wantReason string
	// wantOffset is where the message lay in its topic.
	wantOffset string
	// wantHeaders are the headers the message came with.
	wantHeaders map[string]string
}

func (h *handlerErrors) checkDeadLetters(ctx context.Context, t *testing.T) {
	h.mu.Lock()
	if h.attempts[brokenItem] != 1 {
		t.Errorf("the handler of %s was called %d times, want once: no retry fixes a permanent error", brokenItem, h.attempts[brokenItem])
	}
	if h.brokenTrace != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("the handler saw the trace %s, want the one of the traceparent header", h.brokenTrace)
	}
	h.mu.Unlock()

	if got := recordsIn(ctx, t, h.topic+DLQSuffix); got != 3 {
		t.Fatalf("the dead-letter topic holds %d messages, want 3; dead-lettered keys: %v", got, h.deadLettered)
	}
	byKey := map[string]*kgo.Record{}
	for _, record := range readAll(ctx, t, h.topic+DLQSuffix, 3) {
		byKey[string(record.Key)] = record
	}

	tests := []deadLetterCase{
		{
			key:         brokenItem.key,
			wantValue:   event(t, brokenItem),
			wantReason:  "stake is negative",
			wantOffset:  "3",
			wantHeaders: map[string]string{HeaderEventType: stringEvent, HeaderTraceParent: sentTrace},
		},
		{
			key:        noTypeItem.key,
			wantValue:  event(t, noTypeItem),
			wantReason: "the message has no event-type header",
			wantOffset: "5",
		},
		{
			key:         garbageKey,
			wantValue:   []byte{0xff},
			wantReason:  "decode " + stringEvent,
			wantOffset:  "6",
			wantHeaders: map[string]string{HeaderEventType: stringEvent},
		},
	}
	for _, tt := range tests {
		checkDeadLetter(t, byKey[tt.key], tt, h.cfg.Group)
	}

	if got, _ := h.consumer.metric(t, "dlq_messages_total", map[string]string{"topic": h.topic}); got != 3 {
		t.Errorf("dlq_messages_total = %v, want 3", got)
	}
}

// checkDeadLetter checks one dead-lettered record against what it came with.
func checkDeadLetter(t *testing.T, record *kgo.Record, tt deadLetterCase, group string) {
	t.Helper()
	if record == nil {
		t.Errorf("the dead-letter topic has no message of the key %s", tt.key)
		return
	}
	if string(record.Value) != string(tt.wantValue) {
		t.Errorf("key %s: the value is %q, want it as it came, %q", tt.key, record.Value, tt.wantValue)
	}
	if reason := Header(record, HeaderDLQReason); !strings.HasPrefix(reason, tt.wantReason) {
		t.Errorf("key %s: the reason is %q, want it to start with %q", tt.key, reason, tt.wantReason)
	}
	// Where it came from, for a replay: the group that could not process
	// it, the partition and the offset in its topic.
	for name, want := range map[string]string{HeaderDLQGroup: group, HeaderDLQPartition: "0", HeaderDLQOffset: tt.wantOffset} {
		if got := Header(record, name); got != want {
			t.Errorf("key %s: header %s = %q, want %q", tt.key, name, got, want)
		}
	}
	// The headers it came with and the four of the dead-letter topic,
	// nothing else.
	if len(record.Headers) != len(tt.wantHeaders)+4 {
		t.Errorf("key %s: headers %v, want %v, the reason, the group, the partition and the offset", tt.key, record.Headers, tt.wantHeaders)
	}
	for name, want := range tt.wantHeaders {
		if got := Header(record, name); got != want {
			t.Errorf("key %s: header %s = %q, want %q", tt.key, name, got, want)
		}
	}
}

func (h *handlerErrors) checkSkipped(t *testing.T) {
	if h.deadLettered[unknownKey] {
		t.Error("the event went to the dead-letter topic")
	}
	// Its key went on: the message after it was processed.
	processedAfter := false
	for _, i := range h.succeeded {
		processedAfter = processedAfter || i == item{unknownKey, 2}
	}
	if !processedAfter {
		t.Errorf("the message after the skipped event was not processed: %v", h.succeeded)
	}
}

// A dead-letter write has a time of its own, not the handler's. A handler
// here has a millisecond, which no write to Kafka fits into: under that
// deadline every write would be cut off with its request on the way and
// retried, filling the topic with copies of a message never reported as
// written. With its own time the message lands once, at the first attempt.
func TestDeadLetter_ownDeadline(t *testing.T) {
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

// A message whose dead-letter write failed is not dropped: the write is
// retried, the handler is not called again, and the key's next message
// waits.
func TestDeadLetter_writeFails(t *testing.T) {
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
