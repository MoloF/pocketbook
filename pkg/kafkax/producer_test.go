package kafkax

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"

	"github.com/MoloF/pocketbook/pkg/obs"
)

func newTestProducer(t *testing.T) *Producer {
	t.Helper()
	producer, err := NewProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	return producer
}

// contextWithTrace returns a context that carries a span of a trace made
// up for the test, and the identifier of that trace.
func contextWithTrace(ctx context.Context, t *testing.T) (context.Context, string) {
	t.Helper()
	const traceID = "0af7651916cd43dd8448eb211c80319c"
	id, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		t.Fatal(err)
	}
	span, err := trace.SpanIDFromHex("b7ad6b7169203331")
	if err != nil {
		t.Fatal(err)
	}
	return trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    id,
		SpanID:     span,
		TraceFlags: trace.FlagsSampled,
	})), traceID
}

func TestNewProducerNeedsABroker(t *testing.T) {
	if _, err := NewProducer(ProducerConfig{}); err == nil {
		t.Error("NewProducer accepted a configuration without brokers, want an error")
	}
}

// What a message looks like in Kafka: its key, its value, the event-type
// header with the full name of the event, the trace of the sender; and where
// it lies: the messages of one key in one partition, in the order they were
// sent in.
func TestSendWritesKeyHeadersAndOrder(t *testing.T) {
	ctx := testContext(t)
	const (
		partitions = 3
		keys       = 10
		perKey     = 30
	)
	topic := theStand.NewTopic(ctx, t, partitions)
	producer := newTestProducer(t)
	ctx, traceID := contextWithTrace(ctx, t)

	// Batches that mix the keys, as the outbox mixes the events of players.
	var sent []item
	for seq := 1; seq <= perKey; seq++ {
		batch := make([]Message, 0, keys)
		for k := range keys {
			i := item{key: fmt.Sprintf("player-%d", k), seq: seq}
			sent = append(sent, i)
			batch = append(batch, Message{Topic: topic, Key: i.key, EventType: stringEvent, Payload: event(t, i)})
		}
		confirmed, err := producer.Send(ctx, batch)
		if err != nil || confirmed != len(batch) {
			t.Fatalf("Send = %d, %v; want %d, nil", confirmed, err, len(batch))
		}
	}

	records := readAll(ctx, t, topic, len(sent))
	if got := recordsIn(ctx, t, topic); got != int64(len(sent)) {
		t.Errorf("the topic holds %d records, want %d", got, len(sent))
	}

	partitionOf := map[string]int32{}
	lastSeq := map[string]int{}
	used := map[int32]bool{}
	for _, record := range records {
		key := string(record.Key)
		var got item
		if err := decode(record.Value, &got); err != nil {
			t.Fatalf("offset %d of partition %d: %v", record.Offset, record.Partition, err)
		}
		if got.key != key {
			t.Errorf("the message %s lies under the key %q", got, key)
		}

		if partition, seen := partitionOf[key]; seen && partition != record.Partition {
			t.Errorf("the key %s lies in the partitions %d and %d", key, partition, record.Partition)
		}
		partitionOf[key] = record.Partition
		used[record.Partition] = true
		if got.seq != lastSeq[key]+1 {
			t.Errorf("the key %s: message %d follows message %d", key, got.seq, lastSeq[key])
		}
		lastSeq[key] = got.seq

		if got := header(record, HeaderEventType); got != stringEvent {
			t.Errorf("%s header of %s = %q, want %q", HeaderEventType, key, got, stringEvent)
		}
		// The header is the traceparent of the sender, and a consumer
		// that reads it continues the same trace.
		received := obs.ContextWithTraceParent(context.Background(), header(record, HeaderTraceParent))
		if receivedTrace := trace.SpanContextFromContext(received).TraceID().String(); receivedTrace != traceID {
			t.Errorf("trace of the message %s = %s, want %s", got, receivedTrace, traceID)
		}
	}
	for key := range partitionOf {
		if lastSeq[key] != perKey {
			t.Errorf("the key %s: %d messages arrived, want %d", key, lastSeq[key], perKey)
		}
	}
	if len(used) < 2 {
		t.Errorf("ten keys all lie in the partitions %v of %d: the key does not choose the partition", used, partitions)
	}
}

func TestSendHeaders(t *testing.T) {
	ctx := testContext(t)
	producer := newTestProducer(t)
	const storedTrace = "00-11111111111111111111111111111111-2222222222222222-01"

	tests := []struct {
		name    string
		ctx     func(ctx context.Context, t *testing.T) context.Context
		headers map[string]string
		// want are the headers of the record, in order.
		want []kgo.RecordHeader
	}{
		{
			name: "no trace anywhere",
			ctx:  func(ctx context.Context, _ *testing.T) context.Context { return ctx },
			want: []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(stringEvent)}},
		},
		{
			// The relay sends an event long after the request that wrote
			// it: the trace is the one stored with the event.
			name: "a traceparent stored with the event wins over the context",
			ctx: func(ctx context.Context, t *testing.T) context.Context {
				ctx, _ = contextWithTrace(ctx, t)
				return ctx
			},
			headers: map[string]string{HeaderTraceParent: storedTrace},
			want: []kgo.RecordHeader{
				{Key: HeaderEventType, Value: []byte(stringEvent)},
				{Key: HeaderTraceParent, Value: []byte(storedTrace)},
			},
		},
		{
			name:    "further headers follow in the order of their names",
			ctx:     func(ctx context.Context, _ *testing.T) context.Context { return ctx },
			headers: map[string]string{"b": "2", "a": "1", HeaderEventType: "something else"},
			want: []kgo.RecordHeader{
				{Key: HeaderEventType, Value: []byte(stringEvent)},
				{Key: "a", Value: []byte("1")},
				{Key: "b", Value: []byte("2")},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topic := theStand.NewTopic(ctx, t, 1)
			i := item{key: "player-1", seq: 1}
			confirmed, err := producer.Send(tt.ctx(ctx, t), []Message{{
				Topic: topic, Key: i.key, EventType: stringEvent, Payload: event(t, i), Headers: tt.headers,
			}})
			if err != nil || confirmed != 1 {
				t.Fatalf("Send = %d, %v; want 1, nil", confirmed, err)
			}

			got := readAll(ctx, t, topic, 1)[0].Headers
			if len(got) != len(tt.want) {
				t.Fatalf("headers = %v, want %v", got, tt.want)
			}
			for n := range got {
				if got[n].Key != tt.want[n].Key || string(got[n].Value) != string(tt.want[n].Value) {
					t.Errorf("header %d = %s: %s, want %s: %s", n, got[n].Key, got[n].Value, tt.want[n].Key, tt.want[n].Value)
				}
			}
		})
	}
}

// A message without a payload is a tombstone: a record with no value, which
// compaction takes for the removal of its key, and with the event-type header
// like any other message of its topic. line-service removes a selection from
// line.odds this way. A record with an empty value instead of none would be
// kept by compaction as the last state of the key.
func TestSendWritesAMessageWithoutPayloadAsATombstone(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	producer := newTestProducer(t)

	confirmed, err := producer.Send(ctx, []Message{{Topic: topic, Key: "selection-1", EventType: stringEvent}})
	if err != nil || confirmed != 1 {
		t.Fatalf("Send = %d, %v; want 1, nil", confirmed, err)
	}

	record := readAll(ctx, t, topic, 1)[0]
	if record.Value != nil {
		t.Errorf("the value of the record is %q, want none: a record with an empty value is no tombstone", record.Value)
	}
	if string(record.Key) != "selection-1" {
		t.Errorf("the key of the record is %q, want selection-1", record.Key)
	}
	if got := header(record, HeaderEventType); got != stringEvent {
		t.Errorf("%s header = %q, want %q", HeaderEventType, got, stringEvent)
	}
}

// A message that could not be consumed is not sent, and neither is anything
// else of its batch.
func TestSendRejectsAMessageItMustNotSend(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	producer := newTestProducer(t)

	good := Message{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 1})}
	tests := []struct {
		name   string
		change func(m *Message)
	}{
		{"no topic", func(m *Message) { m.Topic = "" }},
		{"no key", func(m *Message) { m.Key = "" }},
		{"no event type", func(m *Message) { m.EventType = "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bad := good
			tt.change(&bad)
			confirmed, err := producer.Send(ctx, []Message{good, bad, good})
			if err == nil || confirmed != 0 {
				t.Errorf("Send = %d, %v; want 0 and an error", confirmed, err)
			}
		})
	}
	if got := recordsIn(ctx, t, topic); got != 0 {
		t.Errorf("the topic holds %d records after three rejected batches, want none", got)
	}

	t.Run("nothing to send", func(t *testing.T) {
		if confirmed, err := producer.Send(ctx, nil); err != nil || confirmed != 0 {
			t.Errorf("Send = %d, %v; want 0, nil", confirmed, err)
		}
	})
}

// A message too large for a batch of the client is the one failure that
// would let a later message of its key overtake it: the client refuses such
// a record alone, the moment it is handed over, and writes the rest of the
// partition. Send therefore looks at the sizes first, and a batch with a
// message over MaxMessageBytes is not sent at all.
func TestSendRefusesABatchWithAMessageThatIsTooLarge(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	producer := newTestProducer(t)

	const key = "player-1"
	message := func(seq int) Message {
		return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
	}
	// Random bytes, which no compression makes smaller.
	random := func(size int) []byte {
		payload := make([]byte, size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatal(err)
		}
		return payload
	}
	// What a payload may have for the whole message to be exactly at the
	// limit: the key and the event-type header count too.
	largestPayload := MaxMessageBytes - len(key) - len(HeaderEventType) - len(stringEvent)

	t.Run("a message larger than a batch of the client, in the middle of a batch", func(t *testing.T) {
		// Over the megabyte the client puts into one batch.
		huge := Message{Topic: topic, Key: key, EventType: stringEvent, Payload: random(1100 * 1000)}
		confirmed, err := producer.Send(ctx, []Message{message(1), huge, message(3)})
		if err == nil || confirmed != 0 {
			t.Errorf("Send = %d, %v; want 0 and an error", confirmed, err)
		}
		if err != nil && !strings.Contains(err.Error(), "kafka message 2 of 3") {
			t.Errorf("Send error = %q, want it to name the second message of the batch", err)
		}
		if got := recordsIn(ctx, t, topic); got != 0 {
			t.Errorf("the topic holds %d records after the refused batch, want none: a message behind the one that is too large must not be written ahead of it", got)
		}
	})

	t.Run("a message one byte over the limit", func(t *testing.T) {
		over := Message{Topic: topic, Key: key, EventType: stringEvent, Payload: random(largestPayload + 1)}
		if confirmed, err := producer.Send(ctx, []Message{over}); err == nil || confirmed != 0 {
			t.Errorf("Send = %d, %v; want 0 and an error", confirmed, err)
		}
		if got := recordsIn(ctx, t, topic); got != 0 {
			t.Errorf("the topic holds %d records, want none", got)
		}
	})

	// The limit is one the client and a broker with its default settings
	// take: a message of exactly that size is written.
	t.Run("a message exactly at the limit", func(t *testing.T) {
		largest := Message{Topic: topic, Key: key, EventType: stringEvent, Payload: random(largestPayload)}
		if confirmed, err := producer.Send(ctx, []Message{largest}); err != nil || confirmed != 1 {
			t.Fatalf("Send = %d, %v; want 1, nil", confirmed, err)
		}
		if got := recordsIn(ctx, t, topic); got != 1 {
			t.Errorf("the topic holds %d records, want the 1 message at the limit", got)
		}
	})

	t.Run("the headers count", func(t *testing.T) {
		withHeader := Message{
			Topic: topic, Key: key, EventType: stringEvent, Payload: random(largestPayload),
			Headers: map[string]string{"a": "1"},
		}
		if confirmed, err := producer.Send(ctx, []Message{withHeader}); err == nil || confirmed != 0 {
			t.Errorf("Send = %d, %v; want 0 and an error: two bytes of a header put the message over the limit", confirmed, err)
		}
	})
}

// The outbox relies on this: when a message in the middle of a batch fails,
// nothing after it in its partition is written, and the caller is told how
// many messages before it are safe. Sent again from the first unconfirmed
// one, the messages end up in the topic in their order.
//
// The broker refuses a batch here because one message is larger than the
// topic takes. Which of the small messages before it share its batch, and
// fail with it, is up to the timing of the client; that no message after it
// is written is not.
func TestSendFailureInTheMiddleStopsThePartition(t *testing.T) {
	ctx := testContext(t)
	// The topic has its limit from the start. Set on a topic that exists,
	// the limit holds only once the broker has applied it, and on a busy
	// machine the batch below arrived before that and was written whole.
	topic := theStand.NewTopicWith(ctx, t, 1, map[string]string{"max.message.bytes": "2000"})
	producer := newTestProducer(t)

	// Random bytes: a batch that compressed below the limit would pass.
	tooLarge := make([]byte, 8000)
	if _, err := rand.Read(tooLarge); err != nil {
		t.Fatal(err)
	}
	const key = "player-1"
	message := func(seq int) Message {
		return Message{Topic: topic, Key: key, EventType: stringEvent, Payload: event(t, item{key, seq})}
	}
	batch := []Message{message(1), message(2), {Topic: topic, Key: key, EventType: stringEvent, Payload: tooLarge}, message(4), message(5)}

	confirmed, err := producer.Send(ctx, batch)
	if !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("Send = %d, %v; want the error of the broker about the message that is too large", confirmed, err)
	}
	if confirmed > 2 {
		t.Fatalf("Send confirmed %d messages, want at most the 2 before the one that failed", confirmed)
	}
	if got := recordsIn(ctx, t, topic); got != int64(confirmed) {
		t.Fatalf("the topic holds %d records, Send confirmed %d: a message was written after the one that failed, or a confirmed one was not", got, confirmed)
	}

	// The caller sends again from the first unconfirmed message, here
	// without the one no topic will take.
	var again []Message
	for seq := confirmed + 1; seq <= 5; seq++ {
		if seq != 3 {
			again = append(again, message(seq))
		}
	}
	if n, err := producer.Send(ctx, again); err != nil || n != len(again) {
		t.Fatalf("the second Send = %d, %v; want %d, nil", n, err, len(again))
	}

	records := readAll(ctx, t, topic, 4)
	if got := recordsIn(ctx, t, topic); got != 4 {
		t.Errorf("the topic holds %d records, want 4", got)
	}
	for n, wantSeq := range []int{1, 2, 4, 5} {
		var got item
		if err := decode(records[n].Value, &got); err != nil {
			t.Fatal(err)
		}
		if got.seq != wantSeq {
			t.Errorf("record %d of the topic is message %d, want message %d", n, got.seq, wantSeq)
		}
	}
}

// A broker that does not answer must not hold a Send past its deadline: the
// relay would stop publishing without an error.
func TestSendReturnsAtItsDeadline(t *testing.T) {
	const deadline = 300 * time.Millisecond

	tests := []struct {
		name string
		// producer returns a producer whose broker is silent, and the topic
		// to send to.
		producer func(t *testing.T) (*Producer, string)
	}{
		{
			// The client never learns where the topic is.
			name: "a broker that never answers",
			producer: func(t *testing.T) (*Producer, string) {
				silent, _ := silentBroker(t)
				producer, err := NewProducer(ProducerConfig{Brokers: []string{silent}})
				if err != nil {
					t.Fatal(err)
				}
				return producer, "any"
			},
		},
		{
			// The client knows the topic and has written to it: the batch
			// of the next Send leaves at once, and no answer comes. Left
			// to itself the client waits twenty seconds for one.
			name: "a broker that goes silent with a batch on its way",
			producer: func(t *testing.T) (*Producer, string) {
				ctx := testContext(t)
				topic := theStand.NewTopic(ctx, t, 1)
				silent := make(chan struct{})
				producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, silencedBy(silent))
				if err != nil {
					t.Fatal(err)
				}
				first := []Message{{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 1})}}
				if confirmed, err := producer.Send(ctx, first); err != nil || confirmed != 1 {
					t.Fatalf("Send before the broker went silent = %d, %v; want 1, nil", confirmed, err)
				}
				close(silent)
				return producer, topic
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			producer, topic := tt.producer(t)
			ctx, cancel := context.WithTimeout(testContext(t), deadline)
			defer cancel()

			type result struct {
				confirmed int
				err       error
			}
			returned := make(chan result, 1)
			go func() {
				confirmed, err := producer.Send(ctx, []Message{
					{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 2})},
					{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 3})},
				})
				returned <- result{confirmed, err}
			}()

			// Far past the deadline and far short of what the client
			// takes to give up on a silent broker by itself.
			const patience = 10 * time.Second
			select {
			case got := <-returned:
				if !errors.Is(got.err, context.DeadlineExceeded) || got.confirmed != 0 {
					t.Errorf("Send = %d, %v; want 0 and the deadline", got.confirmed, got.err)
				}
				// Neither a record that never found its partition nor a
				// batch on its way to the silent broker stays behind: a
				// later send, or a later write to a dead-letter topic by
				// the same function, would write it.
				if left := heldAfterAMoment(producer.client); left != 0 {
					t.Errorf("the client holds %d records after Send returned at its deadline, want none", left)
				}
				producer.Close()
			case <-time.After(patience):
				t.Errorf("Send has not returned %s after its start, its deadline was %s", patience, deadline)
				// Closing the client fails what it holds: Send returns.
				producer.Close()
				<-returned
			}
		})
	}
}

// heldAfterAMoment is the number of records the client still holds. A record
// that was taken from the client by force is failed first and counted out a
// moment later, so the count gets a second to come down.
func heldAfterAMoment(client *kgo.Client) int64 {
	for waited := time.Duration(0); waited < time.Second; waited += time.Millisecond {
		if client.BufferedProduceRecords() == 0 {
			return 0
		}
		time.Sleep(time.Millisecond)
	}
	return client.BufferedProduceRecords()
}

// The time kept at the end of a send is a tenth of the send, and a second
// at the most.
func TestReserveOf(t *testing.T) {
	tests := []struct {
		left time.Duration
		want time.Duration
	}{
		{left: time.Minute, want: time.Second},
		// The ten seconds of an iteration of the relay and of a write to a
		// dead-letter topic.
		{left: 10 * time.Second, want: time.Second},
		{left: 5 * time.Second, want: 500 * time.Millisecond},
		{left: 100 * time.Millisecond, want: 10 * time.Millisecond},
		{left: 0, want: 0},
		// The deadline has passed.
		{left: -time.Second, want: 0},
	}
	for _, tt := range tests {
		if got := reserveOf(tt.left); got != tt.want {
			t.Errorf("reserveOf(%s) = %s, want %s", tt.left, got, tt.want)
		}
	}
}

// recordDeadlines notes, for every record the client is handed, when the
// context it travels under ends; the zero time when it has no deadline.
type recordDeadlines struct {
	mu   sync.Mutex
	ends []time.Time
}

func (h *recordDeadlines) OnProduceRecordBuffered(record *kgo.Record) {
	end, _ := record.Context.Deadline()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ends = append(h.ends, end)
}

// Send stops sending before its deadline, by the reserve: the records travel
// under a context that ends that much earlier than the one of the caller.
// The time is read off the records, not off a clock: the sends here go
// through at once.
func TestSendStopsSendingBeforeItsDeadline(t *testing.T) {
	tests := []struct {
		name string
		// timeout is the time the caller gives the Send; zero: no deadline.
		timeout time.Duration
		// The records end between wantLeast and wantMost before the caller.
		wantLeast, wantMost time.Duration
	}{
		{name: "a long send keeps a second", timeout: time.Minute, wantLeast: time.Second, wantMost: time.Second},
		{
			// A tenth of what is left when Send gets to it, which is a
			// little less than what the caller gave.
			name:    "a send of five seconds keeps a tenth of them",
			timeout: 5 * time.Second, wantLeast: time.Nanosecond, wantMost: 500 * time.Millisecond,
		},
		{name: "a send without a deadline gives its records none", timeout: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			topic := theStand.NewTopic(ctx, t, 1)
			noted := &recordDeadlines{}
			producer, err := newProducer(ProducerConfig{Brokers: theStand.KafkaBrokers(t)}, kgo.WithHooks(noted))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(producer.Close)

			// The context of the test has a deadline of its own, far away:
			// the one of the caller is taken apart from it.
			sendCtx := context.WithoutCancel(ctx)
			var callerEnds time.Time
			if tt.timeout > 0 {
				var cancel context.CancelFunc
				sendCtx, cancel = context.WithTimeout(sendCtx, tt.timeout)
				defer cancel()
				callerEnds, _ = sendCtx.Deadline()
			}
			batch := []Message{
				{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 1})},
				{Topic: topic, Key: "player-1", EventType: stringEvent, Payload: event(t, item{"player-1", 2})},
			}
			if confirmed, err := producer.Send(sendCtx, batch); err != nil || confirmed != len(batch) {
				t.Fatalf("Send = %d, %v; want %d, nil", confirmed, err, len(batch))
			}

			noted.mu.Lock()
			defer noted.mu.Unlock()
			if len(noted.ends) != len(batch) {
				t.Fatalf("the client was handed %d records, want %d", len(noted.ends), len(batch))
			}
			for n, end := range noted.ends {
				if tt.timeout == 0 {
					if !end.IsZero() {
						t.Errorf("record %d travels under a deadline, %s, and its Send had none", n+1, end)
					}
					continue
				}
				if kept := callerEnds.Sub(end); end.IsZero() || kept < tt.wantLeast || kept > tt.wantMost {
					t.Errorf("record %d: its context ends %s before the deadline of the Send, want between %s and %s",
						n+1, kept, tt.wantLeast, tt.wantMost)
				}
			}
		})
	}
}

// silentBroker listens on a port, accepts every connection and says
// nothing on it. It returns its address and a channel that gets a value for
// every connection it has accepted.
func silentBroker(t *testing.T) (string, <-chan struct{}) {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		accepted  []net.Conn
		connected = make(chan struct{}, 64)
		done      = make(chan struct{})
	)
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, conn)
			mu.Unlock()
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range accepted {
			_ = conn.Close()
		}
	})
	return listener.Addr().String(), connected
}
