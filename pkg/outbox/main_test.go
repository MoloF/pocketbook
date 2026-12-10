package outbox_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of this package run against a real PostgreSQL and a real Kafka:
// one container of each for the package, from the images of the stand, and
// a database and topics of its own for every test.
//
// The database is built by the history of the package alone, under the role
// of a service, wallet: the package has to work in a schema that holds
// nothing but its own tables.
//
// No test sleeps in the hope that something has happened by then. What the
// relay does to Kafka a test learns from the producer it gave the relay;
// what the relay does to the database it learns by looking there until it
// is so, up to a deadline.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

const (
	// testTimeout is the deadline of the context every test works under.
	testTimeout = 2 * time.Minute
	// waitTimeout is how long a test waits for one thing to happen.
	waitTimeout = 45 * time.Second
	// pollInterval is how often a test looks at the database while it waits
	// for the relay to have changed it.
	pollInterval = 5 * time.Millisecond
)

// theStand is set by TestMain before the first test and never changes.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a relay
// that has returned from Run must have stopped everything it started.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: []standtest.History{standtest.PackageHistory("wallet", "outbox")},
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newPool gives the test a database of its own and returns a pool to it
// under the role of the service. The pool is closed when the test ends.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := testContext(t)
	pool, err := pgxpool.New(ctx, theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("create the pool: %v", err)
	}
	// Registered after the drop of the database, so it runs before it.
	t.Cleanup(pool.Close)
	return pool
}

// newProducer returns a producer of the Kafka of the tests.
func newProducer(t *testing.T) *kafkax.Producer {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	return producer
}

// add writes one event in a transaction of its own.
func add(ctx context.Context, t *testing.T, pool *pgxpool.Pool, topic, key string, message outbox.Message) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Does nothing after a commit. After a failed Add it gives the
	// connection back: a pool does not close while a transaction holds one.
	defer func() { _ = tx.Rollback(ctx) }()
	if err := outbox.Add(ctx, tx, outbox.Event{Topic: topic, Key: key, Message: message}); err != nil {
		t.Fatalf("Add = %v, want nil", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// count returns how many events of the outbox match the condition.
func count(ctx context.Context, t *testing.T, pool *pgxpool.Pool, condition string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE "+condition).Scan(&n); err != nil {
		t.Fatalf("count the events where %s: %v", condition, err)
	}
	return n
}

// eventually waits until reached reports true, looking often, and fails the
// test at waitTimeout.
func eventually(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !reached() {
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s", waitTimeout, what)
		}
		time.Sleep(pollInterval)
	}
}

// receive waits for one value of ch, or for ch to be closed.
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

// relayConfig returns the configuration the relays of the tests start from:
// the defaults, with the pauses cut down to what a test can wait for.
func relayConfig() outbox.RelayConfig {
	cfg := outbox.DefaultRelayConfig()
	cfg.IdleDelay = 5 * time.Millisecond
	cfg.RetryMinDelay = time.Millisecond
	cfg.RetryMaxDelay = 10 * time.Millisecond
	return cfg
}

// lockedBuffer is a log the relay writes to from its goroutine while a test
// reads it.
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

// runningRelay is a relay whose Run is in progress.
type runningRelay struct {
	relay  *outbox.Relay
	cancel context.CancelFunc
	done   chan struct{}
}

// startRelay runs a relay that writes its log, and the log of its watchdog,
// to log. The relay is stopped when the test ends, before the pool of the
// test is closed, unless the test has stopped it.
func startRelay(t *testing.T, cfg outbox.RelayConfig, pool *pgxpool.Pool, producer outbox.Producer, log io.Writer) *runningRelay {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(log, nil))
	watchdogConfig := obs.DefaultWatchdogConfig()
	watchdogConfig.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(logger, watchdogConfig)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(cfg, pool, producer, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	running := &runningRelay{relay: relay, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(running.done)
		relay.Run(ctx)
	}()
	t.Cleanup(func() { running.stop(t) })
	return running
}

// stop cancels the context of the relay, as the shutdown of a service does,
// and waits for Run to return.
func (r *runningRelay) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	receive(t, r.done, "the relay to stop")
}

// readTopic reads the topic from its start to the end it has now and
// returns the records in the order they were read, which within a partition
// is the order they were written in.
func readTopic(ctx context.Context, t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		// A fetch with nothing to return is held by the broker this long.
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("end offsets of %s: %v", topic, err)
	}
	// The offsets of a topic of a test start at zero.
	var want int64
	ends.Each(func(end kadm.ListedOffset) {
		if end.Err != nil {
			t.Fatalf("end offset of %s/%d: %v", topic, end.Partition, end.Err)
		}
		want += end.Offset
	})

	ctx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	var records []*kgo.Record
	for int64(len(records)) < want {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("read %s: %d of %d records, then: %v", topic, len(records), want, err)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

// header returns the value of the first header of the record with the given
// name, "" when the record has none.
func header(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
