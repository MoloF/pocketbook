package feedsim

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/feedsim/scenario"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of this package run against a real Kafka: one broker for the
// package, from the image of the stand and with its settings, and topics of
// their own for every test.
//
// Nothing here waits by sleeping for something to happen: a test reads the
// topic until it has the messages it waits for, under a deadline that fails
// it. The tests of the rate are the exception: a rate is a number of
// messages in a time, so one of them runs for a time it measures.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

const (
	// testTimeout is the deadline of the context every test works under.
	testTimeout = 2 * time.Minute
	// waitTimeout is how long a test waits for one thing to happen.
	waitTimeout = 45 * time.Second
)

// theStand is the Kafka of the package: the feed writes its topics. It is
// set by TestMain before the first test and never changes.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a
// publisher that has returned from run, and a service that has returned
// from serve, must have stopped everything they started.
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

// standConfig is a configuration of the service for a test: the values of
// .env.example, with the seed, the rate and the topics of that test. The
// defaults themselves are checked in cmd/feed-simulator; a test that goes
// through the configuration reads its rate and its durations the way the
// service does.
func standConfig(t *testing.T, seed uint64, rate int, writeTo scenario.Topics) Config {
	t.Helper()
	cfg := Config{
		Seed:                  seed,
		Rate:                  rate,
		Events:                50,
		Markets:               5,
		Selections:            2,
		EventLifetime:         120 * time.Second,
		SilentShare:           "0.10",
		Silence:               20 * time.Second,
		RepeatShare:           "0.05",
		StaleShare:            "0.05",
		ResultCorrectionShare: "0",
		ResultCorrectionDelay: 10 * time.Second,
		RawOddsMin:            "1.10",
		RawOddsMax:            "8.00",
		KafkaBrokers:          theStand.KafkaBrokers(t),
		HTTPAddr:              "127.0.0.1:0",
		ShutdownTimeout:       10 * time.Second,
		TracesEndpoint:        "http://localhost:4318/v1/traces",
		topics:                writeTo,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("the configuration of the test: %v", err)
	}
	return cfg
}

// testParams are .env.example's parameters, with the durations already in
// steps at one step a second.
func testParams() scenario.Params {
	return scenario.Params{
		Events:      50,
		Markets:     5,
		Selections:  2,
		Lifetime:    120,
		Silence:     20,
		SilentParts: 1000,
		RepeatParts: 500,
		StaleParts:  500,
		RawOddsMin:  110,
		RawOddsMax:  800,
	}
}

// The full names of the feed's three messages, which the event-type header
// carries.
var (
	oddsEventType        = string((&feedv1.OddsReceived{}).ProtoReflect().Descriptor().FullName())
	resultEventType      = string((&feedv1.ResultReported{}).ProtoReflect().Descriptor().FullName())
	descriptionEventType = string((&feedv1.EventDescribed{}).ProtoReflect().Descriptor().FullName())
)

// testTopics are topics no test makes: for a publisher whose sends a fake
// producer takes.
var testTopics = scenario.Topics{Odds: "odds-of-the-test", Results: "results-of-the-test", Events: "events-of-the-test"}

// newTopics makes the three topics of the feed for one test. One partition
// each, so that a test reads the messages in the order they were written.
func newTopics(ctx context.Context, t *testing.T) scenario.Topics {
	t.Helper()
	return scenario.Topics{
		Odds:    theStand.NewTopic(ctx, t, 1),
		Results: theStand.NewTopic(ctx, t, 1),
		Events:  theStand.NewTopicWith(ctx, t, 1, map[string]string{"cleanup.policy": "compact"}),
	}
}

// lockedBuffer is a log the publisher writes to from its goroutines while a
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

// newTestPublisher returns a publisher of the seed's scenario at the rate,
// whose sends p takes, with a log of its own.
func newTestPublisher(t *testing.T, seed uint64, p producer, rate int) *publisher {
	t.Helper()
	log := &lockedBuffer{}
	return newPublisher(scenario.New(seed, testParams(), testTopics), p, testTopics, rate,
		slog.New(slog.NewJSONHandler(log, nil)), newTestWatchdog(t, log))
}

// runningPublisher is a publisher of a test whose run is in progress.
type runningPublisher struct {
	publisher *publisher
	producer  *kafkax.Producer
	// log is what the publisher wrote: a test names it when it fails, so
	// that a failed send shows.
	log *lockedBuffer

	cancel  context.CancelFunc
	done    chan struct{}
	stopped bool
}

// startPublisher runs a configuration's publisher against the stand's
// broker, with a producer and a client of its own. The feed is made
// by open, as the service makes it, so FEED_RATE and the rest of the
// configuration reach the publisher the way they do in the service. It is
// stopped when the test ends, unless the test has stopped it.
func startPublisher(t *testing.T, cfg Config) *runningPublisher {
	t.Helper()
	log := &lockedBuffer{}
	f, err := open(cfg, obs.New(log, noop.NewTracerProvider()))
	if err != nil {
		t.Fatal(err)
	}
	r := &runningPublisher{
		publisher: f.publisher,
		producer:  f.producer,
		log:       log,
		done:      make(chan struct{}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	go func() {
		defer close(r.done)
		r.publisher.run(ctx)
	}()
	t.Cleanup(func() {
		if !r.stopped {
			r.stop(t)
		}
	})
	return r
}

// stop stops the publisher the way the service's shutdown does: the slots'
// context is cancelled, then the results of the events still live go out,
// then Kafka's client is closed.
func (r *runningPublisher) stop(t *testing.T) {
	t.Helper()
	r.stopped = true
	r.cancel()
	select {
	case <-r.done:
	case <-time.After(waitTimeout):
		t.Fatalf("the publisher did not stop within %s; its log: %s", waitTimeout, r.log.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	r.publisher.finish(ctx)
	r.producer.Close()
}

// admin returns an admin client of the broker of the tests.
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
// partitions' end offsets, which start at zero in a test's topic.
func recordsIn(ctx context.Context, t *testing.T, topic string) int {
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
	return int(total)
}

// readRecords reads the topic from its start until it has want records, and
// returns them in the order they were read, which within a partition is the
// order they were written in.
func readRecords(ctx context.Context, t *testing.T, topic string, want int) []*kgo.Record {
	t.Helper()
	return theStand.ReadUntil(ctx, t, topic, func(records []*kgo.Record) bool { return len(records) >= want })
}

// spanOf returns the first and the last moment of a set of records: the
// moments the publisher handed them to its client, which is what its pacing
// decides.
func spanOf(records []*kgo.Record) (first, last time.Time) {
	first, last = records[0].Timestamp, records[0].Timestamp
	for _, r := range records {
		if r.Timestamp.Before(first) {
			first = r.Timestamp
		}
		if r.Timestamp.After(last) {
			last = r.Timestamp
		}
	}
	return first, last
}

// published is one message a test read back from Kafka: the record as the
// generator made it, and the two fields of the envelope the publisher added
// from the clock.
type published struct {
	record     scenario.Record
	eventID    string
	occurredAt time.Time
}

// readPublished reads the first want messages of the topic and takes each
// apart.
func readPublished(ctx context.Context, t *testing.T, topic string, want int) []published {
	t.Helper()
	read := make([]published, 0, want)
	// A fetch brings whole batches: the records past the ones asked for are
	// left out, so that two runs are compared over the same stretch.
	for _, r := range readRecords(ctx, t, topic, want)[:want] {
		read = append(read, publishedOf(t, r))
	}
	return read
}

// publishedOf decodes one record: the event by the type in its header, with
// the event_id and the occurred_at of the envelope taken out of it, so that
// what is left is what the generator made.
func publishedOf(t *testing.T, r *kgo.Record) published {
	t.Helper()
	eventType := headerOf(t, r, kafkax.HeaderEventType)
	var event scenario.Enveloped
	switch eventType {
	case oddsEventType:
		event = &feedv1.OddsReceived{}
	case resultEventType:
		event = &feedv1.ResultReported{}
	case descriptionEventType:
		if r.Value == nil {
			// A tombstone: there is no envelope to take apart.
			return published{record: scenario.Record{Topic: r.Topic, Key: string(r.Key), EventType: eventType}}
		}
		event = &feedv1.EventDescribed{}
	default:
		t.Fatalf("%s holds a message of the type %q, which the feed does not publish", r.Topic, eventType)
	}
	if err := proto.Unmarshal(r.Value, event); err != nil {
		t.Fatalf("decode a %s of %s: %v", eventType, r.Topic, err)
	}

	envelope := event.GetEnvelope()
	id, occurredAt := envelope.GetEventId(), envelope.GetOccurredAt().AsTime()
	envelope.EventId, envelope.OccurredAt = "", nil
	// The start of a match is the clock's too: the time of its kick-off
	// step in this run.
	if described, is := event.(*feedv1.EventDescribed); is {
		described.StartsAt = nil
	}
	return published{
		record:     scenario.Record{Topic: r.Topic, Key: string(r.Key), EventType: eventType, Event: event},
		eventID:    id,
		occurredAt: occurredAt,
	}
}

// headerOf returns the value of a header of the record.
func headerOf(t *testing.T, r *kgo.Record, name string) string {
	t.Helper()
	for _, header := range r.Headers {
		if header.Key == name {
			return string(header.Value)
		}
	}
	t.Fatalf("a record of %s has no header %s", r.Topic, name)
	return ""
}

// sameMessage tells whether two records carry the same message: the key,
// the type and the event, with the envelope's event_id and occurred_at
// already out of it, and a description's kick-off. The topic is left out:
// two runs of one test write to topics of their own.
func sameMessage(a, b scenario.Record) bool {
	return a.Key == b.Key && a.EventType == b.EventType && a.Kickoff == b.Kickoff && proto.Equal(a.Event, b.Event)
}

// describe names a record in a failure message.
func describe(r scenario.Record) string {
	return fmt.Sprintf("%s %s key=%s %v", r.Topic, r.EventType, r.Key, r.Event)
}
