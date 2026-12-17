package kafkax

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests run against a real Kafka: one broker for the package, from the
// stand's image and settings, and topics of their own for every test.
//
// Nothing waits by sleeping. A test learns that something happened from the
// thing itself: a handler that reports each call, a consumer's signal, a
// second consumer that joined. Every wait has a deadline that fails the test.

// repoRoot is the repository root, seen from this package.
const repoRoot = "../.."

const (
	// testTimeout bounds every test's context.
	testTimeout = 2 * time.Minute
	// waitTimeout is how long a test waits for one thing to happen. A
	// rebalance is the slowest of them: a member of a group learns of it
	// with its next heartbeat, every three seconds.
	waitTimeout = 45 * time.Second
)

// The test events are messages every protobuf installation has, so the
// package is tested without any domain's contracts.
var (
	// stringEvent is the type the handlers of the tests are registered for.
	stringEvent = string((&wrapperspb.StringValue{}).ProtoReflect().Descriptor().FullName())
	// unhandledEvent is a type no test registers a handler for.
	unhandledEvent = string((&wrapperspb.BoolValue{}).ProtoReflect().Descriptor().FullName())
)

// theStand is set by TestMain before the first test and never changes.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a
// consumer that has returned from Run and a producer that is closed must
// have stopped everything they started.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// testContext returns the context a test works under.
func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// item is what a test event's value says: the message's key and its number
// among that key's messages, from 1.
type item struct {
	key string
	seq int
}

func (i item) String() string { return i.key + "/" + strconv.Itoa(i.seq) }

// event encodes an item as a message value.
func event(t *testing.T, i item) []byte {
	t.Helper()
	value, err := proto.Marshal(wrapperspb.String(i.String()))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// itemOf decodes the item a handler was called with.
func itemOf(e *wrapperspb.StringValue) item {
	key, seq, _ := strings.Cut(e.GetValue(), "/")
	n, _ := strconv.Atoi(seq)
	return item{key: key, seq: n}
}

// decode reads the item out of a message value.
func decode(value []byte, into *item) error {
	var e wrapperspb.StringValue
	if err := proto.Unmarshal(value, &e); err != nil {
		return err
	}
	*into = itemOf(&e)
	return nil
}

// writer writes records straight to chosen partitions: a consumer test
// decides where each message lies, and a bug in this package's producer
// must not pass for one in the consumer.
type writer struct {
	client *kgo.Client
}

func newWriter(t *testing.T) *writer {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return &writer{client: client}
}

// write appends the records to their partitions in the order given.
func (w *writer) write(ctx context.Context, t *testing.T, records ...*kgo.Record) {
	t.Helper()
	if err := w.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("write the test messages: %v", err)
	}
}

// eventRecord is a well-formed test record: i's event under i's key, in the
// given partition.
func eventRecord(t *testing.T, topic string, partition int32, i item) *kgo.Record {
	t.Helper()
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Key:       []byte(i.key),
		Value:     event(t, i),
		Headers:   []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(stringEvent)}},
	}
}

// testMessage is a well-formed test message: i's event under i's key.
func testMessage(t *testing.T, topic string, i item) Message {
	t.Helper()
	return Message{Topic: topic, Key: i.key, EventType: stringEvent, Payload: event(t, i)}
}

// messagesOf returns the test messages of one key with the given numbers.
func messagesOf(t *testing.T, topic, key string, seqs ...int) []Message {
	t.Helper()
	batch := make([]Message, len(seqs))
	for n, seq := range seqs {
		batch[n] = testMessage(t, topic, item{key, seq})
	}
	return batch
}

// readAll reads the topic from its start until it has want records, and
// returns them in the order read, which within a partition is the order
// written.
func readAll(ctx context.Context, t *testing.T, topic string, want int) []*kgo.Record {
	t.Helper()
	return theStand.ReadUntil(ctx, t, topic, func(records []*kgo.Record) bool { return len(records) >= want })
}

// seqsIn returns the numbers of every test message the topic holds, in the
// order read.
func seqsIn(ctx context.Context, t *testing.T, topic string) []int {
	t.Helper()
	var seqs []int
	for _, record := range readAll(ctx, t, topic, int(recordsIn(ctx, t, topic))) {
		var i item
		if err := decode(record.Value, &i); err != nil {
			t.Fatalf("offset %d: %v", record.Offset, err)
		}
		seqs = append(seqs, i.seq)
	}
	return seqs
}

// admin returns an admin client of the test broker.
func admin(t *testing.T) *kadm.Client {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return kadm.NewClient(client)
}

// recordsIn returns how many records the topic holds: the sum of its
// partitions' end offsets, which start at zero in a test topic.
func recordsIn(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	ends, err := admin(t).ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("end offsets of %s: %v", topic, err)
	}
	var total int64
	ends.Each(func(end kadm.ListedOffset) {
		if end.Err != nil {
			t.Fatalf("end offset of %s/%d: %v", topic, end.Partition, end.Err)
		}
		total += end.Offset
	})
	return total
}

// committedOffset returns the offset the group has committed for the
// partition, and false when it has committed none.
func committedOffset(ctx context.Context, t *testing.T, group, topic string, partition int32) (int64, bool) {
	t.Helper()
	offsets, err := admin(t).FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("committed offsets of %s: %v", group, err)
	}
	offset, found := offsets.Lookup(topic, partition)
	if !found || offset.At < 0 {
		return 0, false
	}
	return offset.At, true
}

// lockedBuffer is a log the consumer writes to from its goroutines while a
// test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newTestWatchdog returns a watchdog that reports to w.
func newTestWatchdog(t *testing.T, w io.Writer) *obs.Watchdog {
	t.Helper()
	cfg := obs.DefaultWatchdogConfig()
	cfg.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(slog.New(slog.NewJSONHandler(w, nil)), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return watchdog
}

// partitionEvent is one consumer signal.
type partitionEvent struct {
	topic     string
	partition int32
	// order is the signal's place among the test's events.
	order int64
}

// signals collects what a consumer reports about its partitions.
type signals struct {
	assigned chan partitionEvent
	revoked  chan partitionEvent
	paused   chan partitionEvent
	resumed  chan partitionEvent
}

// eventOrder numbers what happens in the package's tests, the consumers'
// signals and what the handlers note, so that two events of one test compare
// by number.
var eventOrder atomic.Int64

func newSignals() *signals {
	// Roomy: a signal must not block the consumer, and no test gets near
	// this many.
	const room = 1024
	return &signals{
		assigned: make(chan partitionEvent, room),
		revoked:  make(chan partitionEvent, room),
		paused:   make(chan partitionEvent, room),
		resumed:  make(chan partitionEvent, room),
	}
}

func (s *signals) config() Signals {
	into := func(ch chan partitionEvent) func(string, int32) {
		return func(topic string, partition int32) {
			ch <- partitionEvent{topic: topic, partition: partition, order: eventOrder.Add(1)}
		}
	}
	return Signals{
		Assigned: into(s.assigned),
		Revoked:  into(s.revoked),
		Paused:   into(s.paused),
		Resumed:  into(s.resumed),
	}
}

// receive waits for one value of ch.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(waitTimeout):
		t.Fatalf("waited %s for %s", waitTimeout, what)
		panic("unreachable")
	}
}

// running is a consumer whose Run is in progress.
type running struct {
	consumer *Consumer
	signals  *signals
	log      *lockedBuffer
	registry *prometheus.Registry

	cancel  context.CancelFunc
	done    chan error
	stopped bool
}

// testConfig returns the test consumers' starting configuration: the
// defaults, with the retry pauses cut to what a test can wait for. Every
// test topic has a group of its own.
func testConfig(t *testing.T, topic string) ConsumerConfig {
	t.Helper()
	cfg := DefaultConsumerConfig()
	cfg.Brokers = theStand.KafkaBrokers(t)
	cfg.Group = topic + "-group"
	cfg.Topics = []string{topic}
	cfg.RetryMinDelay = time.Millisecond
	cfg.RetryMaxDelay = 10 * time.Millisecond
	cfg.CommitInterval = 50 * time.Millisecond
	cfg.FetchMaxWait = 100 * time.Millisecond
	return cfg
}

// prepare builds a consumer with the given string-event handler and does
// not run it yet, so a test may still change it.
func prepare(t *testing.T, cfg ConsumerConfig, handle func(ctx context.Context, e *wrapperspb.StringValue) error) *running {
	t.Helper()
	r := &running{
		signals:  newSignals(),
		log:      &lockedBuffer{},
		registry: prometheus.NewRegistry(),
		done:     make(chan error, 1),
	}
	cfg.Signals = r.signals.config()

	var err error
	r.consumer, err = NewConsumer(cfg, slog.New(slog.NewJSONHandler(r.log, nil)), newTestWatchdog(t, r.log))
	if err != nil {
		t.Fatal(err)
	}
	if err := Handle(r.consumer, handle); err != nil {
		t.Fatal(err)
	}
	r.registry.MustRegister(r.consumer.Collectors()...)
	return r
}

// run starts a prepared consumer's Run. The consumer is stopped when the
// test ends unless the test stopped it.
func (r *running) run(t *testing.T) {
	t.Helper()
	var ctx context.Context
	ctx, r.cancel = context.WithCancel(context.Background())
	go func() { r.done <- r.consumer.Run(ctx) }()
	t.Cleanup(func() {
		if !r.stopped {
			r.stop(t)
		}
	})
}

// start prepares a consumer and runs it.
func start(t *testing.T, cfg ConsumerConfig, handle func(ctx context.Context, e *wrapperspb.StringValue) error) *running {
	t.Helper()
	r := prepare(t, cfg, handle)
	r.run(t)
	return r
}

// stop cancels the consumer's context, as a service's shutdown does, and
// waits for Run to return.
func (r *running) stop(t *testing.T) {
	t.Helper()
	r.stopped = true
	r.cancel()
	if err := receive(t, r.done, "the consumer to stop"); err != nil {
		t.Errorf("Run returned %v, want nil", err)
	}
}

// unfinished returns how many of the partition's records the consumer has
// taken from Kafka and not processed yet: those in its workers' queues and
// in their hands.
func (r *running) unfinished(t *testing.T, topic string, partition int32) int {
	t.Helper()
	r.consumer.mu.Lock()
	p := r.consumer.partitions[topicPartition{topic, partition}]
	r.consumer.mu.Unlock()
	if p == nil {
		t.Fatalf("the consumer does not hold %s/%d", topic, partition)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.offsets.unfinished)
}

// metric returns the value of the consumer's metric with the given labels
// beside the group, and false when there is no such series.
func (r *running) metric(t *testing.T, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := r.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	series:
		for _, metric := range family.GetMetric() {
			found := map[string]string{}
			for _, label := range metric.GetLabel() {
				found[label.GetName()] = label.GetValue()
			}
			for name, value := range labels {
				if found[name] != value {
					continue series
				}
			}
			if metric.GetGauge() != nil {
				return metric.GetGauge().GetValue(), true
			}
			return metric.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

// describe names a set of items for a failure message, a few of them.
func describe(items []item) string {
	const few = 10
	if len(items) <= few {
		return fmt.Sprint(items)
	}
	return fmt.Sprintf("%v and %d more", items[:few], len(items)-few)
}

// silencedConn is a connection to the broker whose writes stop arriving once
// the test says so. To the client that is a broker that has gone silent: no
// request is answered, no connection is closed.
type silencedConn struct {
	net.Conn
	silent <-chan struct{}
}

func (c silencedConn) Write(p []byte) (int, error) {
	select {
	case <-c.silent:
		return len(p), nil
	default:
		return c.Conn.Write(p)
	}
}

// silencedBy is a client option: the broker goes silent once the channel is
// closed.
func silencedBy(silent <-chan struct{}) kgo.Opt {
	return kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return silencedConn{Conn: conn, silent: silent}, nil
	})
}
