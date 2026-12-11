package line

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// The start of the service and the parts it cannot run without: the order
// of the reading back and of the feed, what a part that fails to start does
// to the process, and what a failed write does to the offset of the feed.

// testParts are the parts of the service as serve prepares them, with the
// telemetry they report to; a test replaces what it watches before it starts
// them.
type testParts struct {
	*parts
	cfg           Config
	telemetry     *obs.Telemetry
	stopTelemetry func(context.Context) error
}

func openTestParts(t *testing.T, cfg Config) testParts {
	t.Helper()
	telemetry, stopTelemetry, err := obs.Setup(context.Background(), obs.Config{ServiceName: "line-test", TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		t.Fatal(err)
	}
	p, err := openParts(cfg, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	return testParts{parts: p, cfg: cfg, telemetry: telemetry, stopTelemetry: stopTelemetry}
}

// serveParts runs the parts as serve does and returns what serve returned,
// once it has.
func (tp testParts) serveParts(ctx context.Context, t *testing.T) <-chan error {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- tp.serve(ctx, tp.cfg, listener, tp.telemetry, tp.stopTelemetry) }()
	return served
}

// T-0011 AC-04: no message of the feed is handled before the line is read
// back. The reading back here waits to be let go; the consumer of the feed
// must not start in the meantime, whatever time the reading takes, and
// /healthz answers 503 until it is over.
func TestFeedIsReadOnlyAfterTheLine(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	made := newTopics(ctx, t)
	tp := openTestParts(t, testConfig(t, made))

	letGo := make(chan struct{})
	tp.restore = func(ctx context.Context) error {
		select {
		case <-letGo:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	consuming := make(chan struct{}, 1)
	tp.consume = func(ctx context.Context) error {
		consuming <- struct{}{}
		<-ctx.Done()
		return nil
	}
	served := tp.serveParts(ctx, t)

	select {
	case <-consuming:
		t.Fatal("the feed is read while the line is being read back")
	case <-time.After(500 * time.Millisecond):
	}
	if tp.restored.Load() {
		t.Fatal("the service says it is ready before the line is read back")
	}
	close(letGo)
	select {
	case <-consuming:
	case <-time.After(waitTimeout):
		t.Fatal("the feed is not read once the line is read back")
	}
	if !tp.restored.Load() {
		t.Error("the service is not ready once the line is read back")
	}
	cancel()
	if err := <-served; err != nil {
		t.Errorf("serve = %v after a stop, want nil", err)
	}
}

// Review NB2: a part the service cannot run without that fails to start
// stops the service with its error, and the process with a code that is not
// zero: a service left unready for ever, or ready with no feed, would look
// alive to everything around it.
func TestServiceStopsWhenAPartCannotStart(t *testing.T) {
	broken := errors.New("the client cannot be made")
	var fedWithoutTheLine atomic.Bool
	tests := []struct {
		name    string
		restore func(ctx context.Context) error
		consume func(ctx context.Context) error
		want    string
	}{
		{
			name:    "the reading back",
			restore: func(context.Context) error { return broken },
			consume: func(ctx context.Context) error { fedWithoutTheLine.Store(true); <-ctx.Done(); return nil },
			want:    "read the line back from line.odds: the client cannot be made",
		},
		{
			name:    "the consumer of the feed",
			restore: func(context.Context) error { return nil },
			consume: func(context.Context) error { return broken },
			want:    "read the feed: the client cannot be made",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			made := newTopics(ctx, t)
			tp := openTestParts(t, testConfig(t, made))
			tp.restore, tp.consume = tt.restore, tt.consume

			select {
			case err := <-tp.serveParts(ctx, t):
				if err == nil || err.Error() != tt.want {
					t.Errorf("serve = %v, want %q", err, tt.want)
				}
			case <-time.After(waitTimeout):
				t.Fatalf("the service is still running %s after %s failed", waitTimeout, tt.name)
			}
			if fedWithoutTheLine.Load() {
				t.Error("the feed was read although the line was not read back")
			}
		})
	}
}

// failingSender stands for a broker that does not answer while failing is
// set, and is the real producer once it is not.
type failingSender struct {
	real     sender
	failing  atomic.Bool
	attempts atomic.Int64
}

func (f *failingSender) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	f.attempts.Add(1)
	if f.failing.Load() {
		return 0, errors.New("kafka: the broker does not answer")
	}
	return f.real.Send(ctx, messages)
}

// The offset of the feed is committed only once the broker has the state the
// update made (MEC-KAFKA): while line.odds cannot be written the update is
// tried again and its offset stays where it was; once the broker answers,
// the state is written and the offset moves past the update. A handler that
// let the failure go would commit the offset of an update line.odds never
// got.
func TestOffsetOfTheFeedWaitsForTheBroker(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	tp := openTestParts(t, testConfig(t, made))
	away := &failingSender{real: tp.writer.producer}
	away.failing.Store(true)
	tp.writer.producer = away
	served := tp.serveParts(ctx, t)

	m := newMatch()
	publish(ctx, t, made.odds, oddsOf(m.odds(0, 0, "2.00", 1, time.Now()))...)
	waitFor(t, "the update tried again", func() bool { return away.attempts.Load() >= 3 })
	// Commits come once a second: two of them have had their chance.
	time.Sleep(2 * time.Second)
	if got := committedOf(ctx, t, made.group, made.odds); got != 0 {
		t.Fatalf("the offsets committed of the feed add up to %d while line.odds cannot be written, want 0", got)
	}
	if got := recordsOf(ctx, t, made.line); got != 0 {
		t.Fatalf("line.odds holds %d records, want none", got)
	}

	away.failing.Store(false)
	waitFor(t, "the state in line.odds once the broker answers", func() bool { return recordsOf(ctx, t, made.line) == 1 })
	waitFor(t, "the offset past the update", func() bool { return committedOf(ctx, t, made.group, made.odds) == 1 })
	cancel()
	if err := <-served; err != nil {
		t.Errorf("serve = %v after a stop, want nil", err)
	}
}

// committedOf adds up the offsets the group has committed in the topic.
func committedOf(ctx context.Context, t *testing.T, group, topic string) int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	offsets, err := kadm.NewClient(client).FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	offsets.Each(func(offset kadm.OffsetResponse) {
		if offset.Topic == topic && offset.Err == nil && offset.At > 0 {
			sum += offset.At
		}
	})
	return sum
}

// The client that reads the line back fetches a quarter of a MiB at a time,
// of all the partitions and of each, and gets the control records: with the
// defaults of the client, 50 MB a fetch, the memory of the reading grew with
// what the topic holds, and the process kept it.
func TestReadingBackFetchesLittleAtATime(t *testing.T) {
	client, err := kgo.NewClient(restoreOptions([]string{"localhost:9092"}, "line.odds")...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, tt := range []struct {
		name string
		opt  any
		want any
	}{
		{"FetchMaxBytes", kgo.FetchMaxBytes, int32(256 << 10)},
		{"FetchMaxPartitionBytes", kgo.FetchMaxPartitionBytes, int32(256 << 10)},
		{"KeepControlRecords", kgo.KeepControlRecords, true},
	} {
		if got := client.OptValue(tt.opt); got != tt.want {
			t.Errorf("%s of the reading back = %v, want %v", tt.name, got, tt.want)
		}
	}
}
