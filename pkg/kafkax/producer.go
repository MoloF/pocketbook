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
	// Key chooses the partition: the messages of one key go to one
	// partition and stay in the order they were sent in.
	Key string
	// EventType is the full name of the protobuf message in Payload. It
	// travels in the header event-type.
	EventType string
	Payload   []byte
	// Headers are further headers of the message, such as the traceparent
	// stored with an event in the outbox.
	Headers map[string]string
}

// MaxMessageBytes is the largest message Send takes: its key, its payload
// and the names and values of its headers together.
//
// The limit is there for the order of a key. The client refuses a record
// that fits into no batch of its own, a megabyte by default, at the moment
// the record is handed to it, and writes the other records of the partition
// as if nothing had happened: a later message of the same key would then
// lie in Kafka ahead of the one that was refused. So Send checks the sizes
// before it hands anything over, and a batch with a message that is too
// large is not sent at all.
//
// Half a mebibyte is well under what the client puts into a batch (1 MB)
// and under what a broker takes with its default settings
// (message.max.bytes, about 1 MiB); both count the framing of the record
// and of the batch on top of the message. An event of this system is a few
// hundred bytes.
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

// size is what MaxMessageBytes limits: the bytes of the key, of the payload
// and of the headers of the message.
func (m Message) size() int {
	size := len(m.Key) + len(m.Payload) + len(HeaderEventType) + len(m.EventType)
	for name, value := range m.Headers {
		size += len(name) + len(value)
	}
	return size
}

// record builds the Kafka record of the message. traceParent is the trace of
// the sender; a message that carries a traceparent of its own keeps it.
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

// ProducerConfig is the configuration of a Producer.
type ProducerConfig struct {
	// Brokers are the addresses the client first connects to; it learns the
	// rest of the cluster from them.
	Brokers []string
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c ProducerConfig) Validate() error {
	if len(c.Brokers) == 0 {
		return errors.New("kafka brokers: at least one address is needed")
	}
	return nil
}

// Producer writes messages to Kafka.
type Producer struct {
	client *kgo.Client
	// sending lets one Send work on the client at a time: the flush of one
	// call would otherwise send the part of a batch another call has handed
	// over so far.
	sending turn
}

// turn lets one caller at a time work on a client. It is a lock that a
// context ends the wait for: a caller does not stand behind the write of
// another one past its own deadline, or after it was told to stop.
type turn chan struct{}

func newTurn() turn { return make(turn, 1) }

// take waits until the turn is the caller's. With an error, the one of ctx,
// the turn was not taken and is not to be given back.
func (t turn) take(ctx context.Context) error {
	select {
	case t <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t turn) give() { <-t }

// NewProducer returns a producer. It opens no connection: a broker that is
// down shows in the first Send.
func NewProducer(cfg ProducerConfig) (*Producer, error) {
	return newProducer(cfg)
}

// newProducer is NewProducer with further options of the client: a test
// puts itself between the client and the broker with them.
func newProducer(cfg ProducerConfig, clientOptions ...kgo.Opt) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	options := append(producerOptions(), kgo.SeedBrokers(cfg.Brokers...))
	client, err := kgo.NewClient(append(options, clientOptions...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}
	return &Producer{client: client, sending: newTurn()}, nil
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
		// Lets the deadline of a send fail a batch that is on its way to
		// the broker. Without it the client holds on to such a batch for
		// as long as the broker stays silent, and a send that is over
		// could only take the records from it by force. The price: the
		// batch may have been written, and a caller that sends it again
		// writes a duplicate, which the inbox of a consumer drops.
		kgo.AllowIdempotentProduceCancellation(),
		// The client sends nothing until it is told to: produce hands it a
		// whole batch and then flushes. Left to send by itself, the client
		// sends what it has after a few milliseconds, also when the caller
		// has handed over a part of its batch only. If the broker then
		// refuses that part, the client fails what it holds and takes the
		// rest of the batch for new records: a later message of a key would
		// be written with an earlier one failed.
		kgo.ManualFlushing(),
	}
}

// Send writes the messages in the order given and waits until the brokers
// have confirmed them or ctx is done; ctx is the deadline of the send.
//
// Send is back by that deadline, not some time after it. It stops sending a
// little before: a tenth of the time it was given, and a second at the most,
// is kept for taking out of the client what was not confirmed.
//
// It returns how many of the first messages are confirmed. When that is
// fewer than all of them, err says what stopped the first one that is not.
// The messages after that one are to be sent again: some of them may have
// been written already, so a second send can write a duplicate, but never
// a message ahead of an earlier one of its key. Two things hold that:
//
//   - The client is given the whole batch before it sends any of it, and it
//     fails everything it holds for a partition together with the batch that
//     failed there. Nothing of a Send is left in the client when the Send
//     returns: what was not confirmed by then is failed, and no later flush
//     writes it.
//   - The one record the client fails alone, with the later records of its
//     partition going on, is a record too large for any batch. Such a
//     message never reaches the client: every message is validated first,
//     and one that is not valid, a message over MaxMessageBytes among them,
//     fails the whole batch with nothing sent.
//
// One Send works at a time; a second one waits for it, for as long as its
// own ctx lets it.
//
// A message without a traceparent header gets the trace of ctx.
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

// abortReserve is the most of the time of a send that is kept for taking the
// unconfirmed records out of the client. The client is told to send until
// the reserve is left of the deadline of the caller; the rest is for the
// client to let go of what it still holds, so that the send is over by its
// deadline.
//
// It is also the time the client gets to let go when a send is cancelled
// that has no deadline.
const abortReserve = time.Second

// reserveOf is the reserve of a send that has left that much time: a tenth
// of it, and abortReserve at the most.
//
// The reserve is the small part. A client lets go of a batch on its way to a
// silent broker in a tenth of a second, in the tests of this package, so a
// send of a second or more keeps enough for that. A shorter send keeps too
// little and does not get more: half of a short send, which is what this
// was, cut off writes that needed the other half, and every write that is
// cut off with its request on the way is a copy in the topic. When the
// reserve is not enough the records are taken from the client by force: see
// takeOut.
func reserveOf(left time.Duration) time.Duration {
	return max(0, min(abortReserve, left/10))
}

// produce hands the records to the client in the order given, tells it to
// send them and waits until every one of them is confirmed or failed. It
// returns how many of the first records are confirmed and the error of the
// first one that is not.
//
// The client sends nothing before it has the whole batch (ManualFlushing in
// producerOptions): the caller must not run two calls on one client at once.
//
// ctx is the deadline, and produce is back by it. The records travel under a
// context that ends earlier, by the reserve. When that one is done, the
// records that are not confirmed are failed and taken out of the client in
// the time kept for it, a batch on its way to a silent broker included,
// which is what AllowIdempotentProduceCancellation is for: a record left
// behind would be written by the flush of a later call, behind records that
// call sent after it.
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

// takeOut fails the records the client still holds and waits, for the time
// given at the most, until the client has let go of them: a request on its
// way has to end first, which the context of its records, done by now, makes
// it do. When that time is not enough it takes the records from the client
// by force.
//
// Taken by force, the records of a request on its way are failed without its
// answer. The client then gives up the sequence numbers it had used and
// starts a new epoch, so the broker does not take the next batch for a
// repeat of that one.
func takeOut(ctx context.Context, client *kgo.Client, within time.Duration) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), within)
	defer cancel()
	if err := client.AbortBufferedRecords(abortCtx); err != nil {
		client.UnsafeAbortBufferedRecords()
	}
}
