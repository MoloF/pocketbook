package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests run the command against a real Kafka, and the replay test's
// groups keep their inboxes in a real PostgreSQL: one container of each for
// the package, from the stand's images. Nothing waits by sleeping: a test
// polls the thing it waits for, with a deadline in seconds.

const repoRoot = "../.."

const (
	testTimeout = 2 * time.Minute
	// waitTimeout is how long a test waits for one thing to happen; a new
	// group needs a rebalance first.
	waitTimeout = 45 * time.Second
)

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Kafka:    true,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: []standtest.History{standtest.PackageHistory("wallet", "inbox")},
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// eventType is the test events' type: a message every protobuf installation
// has. Its value is the event_id the inbox records.
var eventType = string((&wrapperspb.StringValue{}).ProtoReflect().Descriptor().FullName())

// command runs the command and returns its exit code and what it printed.
func command(ctx context.Context, args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(ctx, args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestUsage(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{"no command", nil},
		{"an unknown command", []string{"purge", "-topic", "a.dlq"}},
		{"list without a topic", []string{"list"}},
		{"replay of nothing", []string{"replay", "-topic", "a.dlq"}},
		{"replay of a place and of all", []string{"replay", "-topic", "a.dlq", "-all", "-partition", "0", "-offset", "1"}},
		{"replay of half a place", []string{"replay", "-topic", "a.dlq", "-partition", "0"}},
		{"replay of the other half", []string{"replay", "-topic", "a.dlq", "-offset", "3"}},
		{"replay of a partition past int32", []string{"replay", "-topic", "a.dlq", "-partition", "4294967296", "-offset", "0"}},
		{"an argument that is no flag", []string{"list", "-topic", "a.dlq", "extra"}},
		{"no time", []string{"list", "-topic", "a.dlq", "-timeout", "0s"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, _, stderr := command(context.Background(), tt.args...)
			if code != 2 {
				t.Errorf("exit code %d, want 2", code)
			}
			if !strings.Contains(stderr, "usage:") {
				t.Errorf("stderr %q does not show the usage", stderr)
			}
		})
	}
}

// A failure is exit code 1 and one line.
func TestFailureIsOneLine(t *testing.T) {
	ctx := testContext(t)
	code, _, stderr := command(ctx, "replay", "-topic", "feed.results", "-all", "-brokers", strings.Join(theStand.KafkaBrokers(t), ","))
	if code != 1 {
		t.Errorf("exit code %d, want 1", code)
	}
	if lines := strings.Count(stderr, "\n"); lines != 1 || !strings.Contains(stderr, "not a dead-letter topic") {
		t.Errorf("stderr %q, want one line that says the topic is no dead-letter topic", stderr)
	}
}

// group is one of the topic's consumer groups, with its own inbox in the
// database: it applies an event once, whatever is delivered.
type group struct {
	name     string
	inbox    *inbox.Inbox
	consumer *kafkax.Consumer
	// broken is the event the handler refuses for good while it is set.
	broken atomic.Value
	// calls counts the deliveries of each event to the handler.
	mu    sync.Mutex
	calls map[string]int
}

func startGroup(ctx context.Context, t *testing.T, pool *pgxpool.Pool, topic, name string) *group {
	t.Helper()
	g := &group{name: name, calls: map[string]int{}}
	g.broken.Store("")
	var err error
	if g.inbox, err = inbox.New(name); err != nil {
		t.Fatal(err)
	}

	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.Group, cfg.Topics = theStand.KafkaBrokers(t), name, []string{topic}
	cfg.RetryMinDelay, cfg.RetryMaxDelay = 10*time.Millisecond, 100*time.Millisecond
	cfg.FetchMaxWait = 100 * time.Millisecond
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	watchdogConfig := obs.DefaultWatchdogConfig()
	watchdogConfig.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(logger, watchdogConfig)
	if err != nil {
		t.Fatal(err)
	}
	if g.consumer, err = kafkax.NewConsumer(cfg, logger, watchdog); err != nil {
		t.Fatal(err)
	}
	err = kafkax.Handle(g.consumer, func(ctx context.Context, e *wrapperspb.StringValue) error {
		g.mu.Lock()
		g.calls[e.GetValue()]++
		g.mu.Unlock()
		if e.GetValue() == g.broken.Load() {
			return kafkax.Permanent(errors.New("the bet is not there"))
		}
		id, err := uuid.Parse(e.GetValue())
		if err != nil {
			return kafkax.Permanent(err)
		}
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, err := g.inbox.Record(ctx, tx, id)
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)
	go func() { done <- g.consumer.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("the consumer of %s: %v", name, err)
		}
	})
	return g
}

func (g *group) callsOf(id string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls[id]
}

// recorded counts the events the group's inbox holds.
func recorded(ctx context.Context, t *testing.T, pool *pgxpool.Pool, consumer string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM inbox WHERE consumer = $1", consumer).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func recordsIn(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	ends.Each(func(end kadm.ListedOffset) { total += end.Offset })
	return total
}

// replayRun is TestReplay_appliedOnce's world: two groups of one topic,
// each with its inbox, and the two events written to it.
type replayRun struct {
	topic   string
	brokers string
	pool    *pgxpool.Pool
	a, b    *group
	// failed is the event group a cannot process until its cause is fixed;
	// other is the event both groups process at once.
	failed, other string
}

// A message one group could not process goes to the dead-letter topic, and
// `dlq replay` sends it back with its key and headers. The group it failed
// in applies it once, now that the cause is fixed; the other group reads the
// copy too and drops it by its inbox.
func TestReplay_appliedOnce(t *testing.T) {
	ctx := testContext(t)
	r := startReplayRun(ctx, t)
	r.checkList(ctx, t)

	// The cause is fixed, and the message goes back.
	r.a.broken.Store("")
	code, stdout, stderr := command(ctx, "replay", "-topic", r.topic+kafkax.DLQSuffix, "-all", "-brokers", r.brokers)
	if code != 0 {
		t.Fatalf("dlq replay: exit code %d, %s", code, stderr)
	}
	if !strings.Contains(stdout, "1 messages sent to "+r.topic) {
		t.Errorf("dlq replay printed %q, want it to say one message was sent to %s", stdout, r.topic)
	}

	duplicatesOfB := r.b.inbox.Collectors()[0]
	standtest.Eventually(t, waitTimeout, "group a to apply the replayed event and group b to drop its copy", func() bool {
		return recorded(ctx, t, r.pool, r.a.name) == 2 && testutil.ToFloat64(duplicatesOfB) == 1
	})

	t.Run("the group that failed applies it once", func(t *testing.T) {
		if got := r.a.callsOf(r.failed); got != 2 {
			t.Errorf("group a was handed the event %d times, want 2: the failure and the replay", got)
		}
		if got := recorded(ctx, t, r.pool, r.a.name); got != 2 {
			t.Errorf("the inbox of group a holds %d events, want 2", got)
		}
	})
	t.Run("the other group drops the copy by its inbox", func(t *testing.T) {
		if got := r.b.callsOf(r.failed); got != 2 {
			t.Errorf("group b was handed the event %d times, want 2: the original and the copy", got)
		}
		if got := testutil.ToFloat64(duplicatesOfB); got != 1 {
			t.Errorf("inbox_duplicates_total of group b = %v, want 1", got)
		}
		if got := recorded(ctx, t, r.pool, r.b.name); got != 2 {
			t.Errorf("the inbox of group b holds %d events, want 2", got)
		}
		if got := r.b.callsOf(r.other); got != 1 {
			t.Errorf("group b was handed the other event %d times, want once: it was not replayed", got)
		}
	})
	t.Run("the copy has the key, the partition and the headers of the original", func(t *testing.T) {
		r.checkCopy(ctx, t)
	})
}

// startReplayRun writes the two events and starts both groups: group a
// cannot process the first event yet, as what it names is not there, and
// group b processes both. It returns once a has dead-lettered that event.
func startReplayRun(ctx context.Context, t *testing.T) *replayRun {
	t.Helper()
	r := &replayRun{
		topic:   theStand.NewTopic(ctx, t, 2),
		brokers: strings.Join(theStand.KafkaBrokers(t), ","),
		pool:    theStand.NewPool(ctx, t, 10),
		failed:  uuid.Must(uuid.NewV7()).String(),
		other:   uuid.Must(uuid.NewV7()).String(),
	}
	theStand.CreateTopic(ctx, t, r.topic+kafkax.DLQSuffix, 2)
	sendEvents(ctx, t, r.topic, map[string]string{"player-1": r.failed, "player-2": r.other})

	r.a = startGroup(ctx, t, r.pool, r.topic, r.topic+"-a")
	r.a.broken.Store(r.failed)
	r.b = startGroup(ctx, t, r.pool, r.topic, r.topic+"-b")
	standtest.Eventually(t, waitTimeout, "group a to dead-letter one event and process the other, group b to process both", func() bool {
		return recordsIn(ctx, t, r.topic+kafkax.DLQSuffix) == 1 &&
			recorded(ctx, t, r.pool, r.a.name) == 1 && recorded(ctx, t, r.pool, r.b.name) == 2
	})
	return r
}

// sendEvents sends one event per key, its value the event's ID.
func sendEvents(ctx context.Context, t *testing.T, topic string, idByKey map[string]string) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	var messages []kafkax.Message
	for key, id := range idByKey {
		payload, err := proto.Marshal(wrapperspb.String(id))
		if err != nil {
			t.Fatal(err)
		}
		messages = append(messages, kafkax.Message{Topic: topic, Key: key, EventType: eventType, Payload: payload,
			Headers: map[string]string{kafkax.HeaderTraceParent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}})
	}
	if _, err := producer.Send(ctx, messages); err != nil {
		t.Fatal(err)
	}
}

// checkList checks that `dlq list` shows the dead letter without its body.
func (r *replayRun) checkList(ctx context.Context, t *testing.T) {
	t.Helper()
	code, stdout, stderr := command(ctx, "list", "-topic", r.topic+kafkax.DLQSuffix, "-brokers", r.brokers)
	if code != 0 {
		t.Fatalf("dlq list: exit code %d, %s", code, stderr)
	}
	for _, want := range []string{`key="player-1"`, "event-type=" + eventType, "dlq-group=" + r.a.name, `dlq-reason="the bet is not there"`, "1 messages in"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("dlq list printed %q, want %q in it", stdout, want)
		}
	}
	if strings.Contains(stdout, r.failed) {
		t.Errorf("dlq list printed the body of the message: %q", stdout)
	}
}

func (r *replayRun) checkCopy(ctx context.Context, t *testing.T) {
	records := theStand.ReadUntil(ctx, t, r.topic, func(records []*kgo.Record) bool { return len(records) >= 3 })
	original, replayed := originalAndCopy(records, r.failed)
	if original == nil || replayed == nil {
		t.Fatalf("the topic holds the event %s as original %v and copy %v, want both", r.failed, original != nil, replayed != nil)
	}
	if string(replayed.Key) != string(original.Key) || replayed.Partition != original.Partition {
		t.Errorf("the copy lies under the key %q in partition %d, want the key %q and partition %d of the original",
			replayed.Key, replayed.Partition, original.Key, original.Partition)
	}
	for _, name := range []string{kafkax.HeaderEventType, kafkax.HeaderTraceParent} {
		if kafkax.Header(replayed, name) != kafkax.Header(original, name) {
			t.Errorf("header %s of the copy = %q, want %q", name, kafkax.Header(replayed, name), kafkax.Header(original, name))
		}
	}
	if got, want := kafkax.Header(replayed, kafkax.HeaderDLQReplayedFrom), r.topic+kafkax.DLQSuffix+"/"; !strings.HasPrefix(got, want) {
		t.Errorf("dlq-replayed-from = %q, want it to start with %q", got, want)
	}
	for _, h := range replayed.Headers {
		if strings.HasPrefix(h.Key, "dlq-") && h.Key != kafkax.HeaderDLQReplayedFrom {
			t.Errorf("the copy carries the header %s of the dead-letter topic", h.Key)
		}
	}
}

// originalAndCopy finds the event id among the records: the one written
// first and the one replay sent.
func originalAndCopy(records []*kgo.Record, id string) (original, replayed *kgo.Record) {
	for _, record := range records {
		var e wrapperspb.StringValue
		if err := proto.Unmarshal(record.Value, &e); err != nil || e.GetValue() != id {
			continue
		}
		if kafkax.Header(record, kafkax.HeaderDLQReplayedFrom) == "" {
			original = record
		} else {
			replayed = record
		}
	}
	return original, replayed
}
