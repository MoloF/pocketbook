package kafkax

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// Message is one event on its way to Kafka.
type Message struct {
	Topic string
	// Key chooses the partition: a key's messages go to one partition and
	// stay in the order they were sent.
	Key string
	// EventType is the full name of the protobuf message in Payload. It
	// travels in the header event-type.
	EventType string
	Payload   []byte
	// Headers are further headers, such as the traceparent the outbox
	// stored with an event.
	Headers map[string]string
}

// MaxMessageBytes is the largest message Send takes: its key, payload and
// header names and values together.
//
// The limit guards a key's order. The client refuses a record that fits no
// batch of its own, a megabyte by default, the moment it is handed over, and
// writes the partition's other records as if nothing had happened: a later
// message of the key would overtake the refused one. So Send checks the
// sizes before it hands anything over.
//
// Half a mebibyte leaves room for the record and batch framing under both
// the client's batch (1 MB) and a default broker's message.max.bytes (about
// 1 MiB). An event of this system is a few hundred bytes.
const MaxMessageBytes = 512 << 10

// Validate tells whether the message can be sent. Send refuses a whole
// batch for one message that cannot; the outbox asks before it stores an
// event, so that one that could never be sent does not get into the queue.
func (m Message) Validate() error {
	switch {
	case m.Topic == "":
		return errors.New("no topic")
	case m.Key == "":
		// Without a key the message would land on any partition, and its
		// order among the events of its entity would be lost.
		return errors.New("no key")
	case m.EventType == "":
		// A consumer cannot decode a message that does not say what it is.
		return errors.New("no event type")
	}
	if size := m.size(); size > MaxMessageBytes {
		return fmt.Errorf("the message is %d bytes, more than the %d a message may have", size, MaxMessageBytes)
	}
	return nil
}

// size is what MaxMessageBytes limits: the key, payload and header bytes.
func (m Message) size() int {
	size := len(m.Key) + len(m.Payload) + len(HeaderEventType) + len(m.EventType)
	for name, value := range m.Headers {
		size += len(name) + len(value)
	}
	return size
}

// record builds the message's Kafka record. traceParent is the sender's
// trace; a message with a traceparent of its own keeps it.
func (m Message) record(traceParent string) *kgo.Record {
	headers := []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(m.EventType)}}
	// Sorted: the same message gives the same record every time.
	for _, name := range slices.Sorted(maps.Keys(m.Headers)) {
		if name == HeaderEventType {
			continue
		}
		headers = append(headers, kgo.RecordHeader{Key: name, Value: []byte(m.Headers[name])})
	}
	if _, has := m.Headers[HeaderTraceParent]; !has && traceParent != "" {
		headers = append(headers, kgo.RecordHeader{Key: HeaderTraceParent, Value: []byte(traceParent)})
	}
	return &kgo.Record{
		Topic:   m.Topic,
		Key:     []byte(m.Key),
		Value:   m.Payload,
		Headers: headers,
	}
}

// ProducerConfig configures a Producer.
type ProducerConfig struct {
	// Brokers are the addresses the client first connects to; it learns the
	// rest of the cluster from them.
	Brokers []string
	// SASL is the account the client signs in with; none speaks PLAINTEXT.
	SASL SASL
}

// Validate checks what the types of the fields do not.
func (c ProducerConfig) Validate() error {
	if len(c.Brokers) == 0 {
		return errors.New("kafka brokers: at least one address is needed")
	}
	return c.SASL.Validate()
}

// Producer writes messages to Kafka.
type Producer struct {
	client *kgo.Client
	// sending lets one Send work on the client at a time: the flush of one
	// call would otherwise send the part of a batch another call has handed
	// over so far.
	sending Turns
}

// NewProducer returns a producer. It opens no connection: a broker that is
// down shows in the first Send.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	return newProducer(cfg)
}

// newProducer is NewProducer with extra client options, through which a
// test stands between the client and the broker.
func newProducer(cfg ProducerConfig, clientOptions ...kgo.Opt) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	options := append(producerOptions(), kgo.SeedBrokers(cfg.Brokers...))
	options = append(options, cfg.SASL.options()...)
	client, err := kgo.NewClient(append(options, clientOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	return &Producer{client: client, sending: NewTurns(1)}, nil
}

// producerOptions are the options of every client of this package that
// writes: the producer, and the consumer, which writes to the dead-letter
// topics.
func producerOptions() []kgo.Opt {
	return []kgo.Opt{
		// A write counts once every in-sync replica has it. The client is
		// idempotent unless told otherwise: the broker drops the copy of a
		// batch the client had to send again.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// The partition is a hash of the key, the one the Java client
		// computes: one key, one partition, whoever wrote the message.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		// Lets a send's deadline fail a batch on its way to the broker.
		// Without it the client holds such a batch for as long as the
		// broker stays silent, and a send that is over could only take the
		// records by force. The price: the batch may have been written,
		// and sending it again writes a duplicate, which a consumer's inbox
		// drops.
		kgo.AllowIdempotentProduceCancellation(),
		// The client sends nothing until told to: produce hands it a whole
		// batch and then flushes. Left to itself, the client sends what it
		// has after a few milliseconds, part of a batch too; if the broker
		// refuses that part, the client fails what it holds and takes the
		// rest for new records, writing a key's later message with an
		// earlier one failed.
		kgo.ManualFlushing(),
	}
}

// Send writes the messages in the order given and waits until the brokers
// have confirmed them or ctx, the send's deadline, is done.
//
// Send is back by that deadline, not after it: it stops sending a tenth of
// its time earlier, a second at most, to take out of the client what was not
// confirmed.
//
// It returns how many of the first messages are confirmed; when that is not
// all of them, err says what stopped the first one that is not. The rest are
// to be sent again: some may be written already, so a second send can write
// a duplicate, but never a message ahead of an earlier one of its key. Two
// things hold that:
//
//   - The client gets the whole batch before it sends any of it, and fails
//     everything it holds for a partition together with the batch that
//     failed there. Nothing of a Send is left in the client when it returns:
//     what was not confirmed by then is failed, and no later flush writes it.
//   - The one record the client fails alone, letting the partition's later
//     records through, is a record too large for any batch. Every message is
//     validated first, and one over MaxMessageBytes fails the whole batch
//     with nothing sent.
//
// One Send works at a time; a second one waits for it as long as its own ctx
// lets it.
//
// A message without a traceparent header gets ctx's trace.
func (p *Producer) Send(ctx context.Context, messages []Message) (int, error) {
	traceParent := obs.TraceParent(ctx)
	records := make([]*kgo.Record, len(messages))
	for i, message := range messages {
		if err := message.Validate(); err != nil {
			// Nothing is sent: the caller has a batch it must not send.
			return 0, fmt.Errorf("kafka message %d of %d: %w", i+1, len(messages), err)
		}
		records[i] = message.record(traceParent)
	}

	if err := p.sending.take(ctx); err != nil {
		return 0, fmt.Errorf("kafka: %w", err)
	}
	defer p.sending.give()
	return produce(ctx, p.client, records)
}

// Close fails what is still on its way and closes the connections.
func (p *Producer) Close() {
	p.client.Close()
}

// abortReserve is the most of a send's time kept for taking unconfirmed
// records out of the client: the client sends until only the reserve is left
// before the caller's deadline, and the reserve is for it to let go of what
// it still holds. A cancelled send without a deadline gets this long to let
// go.
const abortReserve = time.Second

// reserveOf is the reserve of a send with that much time left: a tenth of
// it, abortReserve at most.
//
// In this package's tests a client lets go of a batch bound for a silent
// broker within 100 ms, so a send of a second or more keeps enough.
// A shorter send keeps too little and gets no more: a larger share would cut
// off writes that needed the time, and every write cut off with its request
// on the way is a copy in the topic. When the reserve is not enough, takeOut
// takes the records by force.
func reserveOf(left time.Duration) time.Duration {
	return max(0, min(abortReserve, left/10))
}

// produce hands the records to the client in order, flushes, and waits until
// each is confirmed or failed. It returns how many of the first records are
// confirmed and the first unconfirmed one's error.
//
// The client sends nothing before it has the whole batch (ManualFlushing), so
// the caller must not run two calls on one client at once.
//
// ctx is the deadline, and produce is back by it. The records travel under a
// context that ends a reserve earlier; then the unconfirmed ones are failed
// and taken out of the client in the reserve, a batch on its way to a silent
// broker included (AllowIdempotentProduceCancellation). A record left behind
// would be written by a later call's flush, behind records that call sent
// after it.
func produce(ctx context.Context, client *kgo.Client, records []*kgo.Record) (int, error) {
	if err := ctx.Err(); err != nil {
		// Nothing is handed to the client.
		return 0, fmt.Errorf("kafka: %w", err)
	}
	reserve := abortReserve
	sendCtx := ctx
	if deadline, has := ctx.Deadline(); has {
		reserve = reserveOf(time.Until(deadline))
		var cancel context.CancelFunc
		sendCtx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}

	// The client calls the promises one after another, on a goroutine of
	// its own, in the order the outcomes arrive.
	outcomes := make([]error, len(records))
	var pending sync.WaitGroup
	pending.Add(len(records))
	for i, record := range records {
		client.Produce(sendCtx, record, func(_ *kgo.Record, err error) {
			outcomes[i] = err
			pending.Done()
		})
	}

	flushErr := client.Flush(sendCtx)
	if flushErr != nil {
		// The time to send is over with records still in the client: handed
		// over and not sent, or sent and not answered.
		takeOut(ctx, client, reserve)
	}
	pending.Wait()

	for i, err := range outcomes {
		if err == nil {
			continue
		}
		// A record that was taken out of the client says so and not why.
		// The reason is the one the send ended for.
		if flushErr != nil && errors.Is(err, kgo.ErrAborting) {
			err = flushErr
		}
		return i, fmt.Errorf("kafka: %w", err)
	}
	return len(records), nil
}

// takeOut fails the records the client still holds and gives the client
// up to within to let go of them, so a request on its way can end first: its
// records' context is done by now. After that it takes them by force.
//
// Taken by force, a request's records fail without its answer; the client
// then drops the sequence numbers it used and starts a new epoch, so the
// broker does not take the next batch for a repeat of that one.
func takeOut(ctx context.Context, client *kgo.Client, within time.Duration) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), within)
	defer cancel()
	if err := client.AbortBufferedRecords(abortCtx); err != nil {
		client.UnsafeAbortBufferedRecords()
	}
}
