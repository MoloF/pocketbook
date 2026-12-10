package kafkax

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// The client remembers a paused partition for as long as it lives, also
// after the group has taken the partition away. A consumer that gave up a
// paused partition and left it paused would never read it again when the
// group gave it back.
func TestRevokedPartitionIsNotLeftPaused(t *testing.T) {
	const topic = "settlement.events"
	cfg := DefaultConsumerConfig()
	cfg.Brokers = theStand.KafkaBrokers(t)
	cfg.Group = "wallet"
	cfg.Topics = []string{topic}
	consumer, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), newTestWatchdog(t, io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	// A client of its own: the test plays the group, and calls what the
	// client would call in a rebalance.
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	consumer.client = client
	ctx := testContext(t)

	consumer.onAssigned(ctx, client, map[string][]int32{topic: {0, 1}})
	if len(consumer.partitions) != 2 {
		t.Fatalf("the consumer holds %d partitions after it was given two", len(consumer.partitions))
	}
	// Partition 0 is paused the way take pauses it: a queue of it is full.
	p := consumer.partitions[topicPartition{topic, 0}]
	queue := make(chan *kgo.Record, 1)
	queue <- &kgo.Record{}
	consumer.pause(p, queue)
	if paused := client.PauseFetchPartitions(nil); len(paused[topic]) != 1 {
		t.Fatalf("paused partitions = %v, want partition 0 of %s", paused, topic)
	}

	consumer.onRevoked(ctx, client, map[string][]int32{topic: {0}})

	if paused := client.PauseFetchPartitions(nil); len(paused) != 0 {
		t.Errorf("the client still has the partitions %v paused after partition 0 was given up", paused)
	}
	if _, held := consumer.partitions[topicPartition{topic, 0}]; held || len(consumer.partitions) != 1 {
		t.Errorf("the consumer holds %d partitions, want only partition 1", len(consumer.partitions))
	}

	// A partition the consumer does not hold, and the call the client makes
	// at the end of every group session, with nothing taken away.
	consumer.onRevoked(ctx, client, map[string][]int32{topic: {5}})
	consumer.onRevoked(ctx, client, nil)
	if len(consumer.partitions) != 1 {
		t.Errorf("the consumer holds %d partitions, want partition 1 still", len(consumer.partitions))
	}
	consumer.onRevoked(ctx, client, map[string][]int32{topic: {1}})
	if len(consumer.partitions) != 0 {
		t.Errorf("the consumer holds %d partitions after both were given up", len(consumer.partitions))
	}
}

// stallWatcher is a log that tells the test when the watchdog has written
// to it.
type stallWatcher struct {
	slog.Handler
	stalled chan string // the loop of every reported stall
}

func (w stallWatcher) Handle(ctx context.Context, record slog.Record) error {
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "loop" {
			w.stalled <- attr.Value.String()
		}
		return true
	})
	return w.Handler.Handle(ctx, record)
}

// Every attempt of a handler is a piece of work the watchdog watches: a
// handler that does not return when its time is over is reported under the
// loop of the consumer.
func TestWatchdogSeesAHandlerThatIgnoresItsDeadline(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = 50 * time.Millisecond

	stalled := make(chan string, 4)
	watchdog, err := obs.NewWatchdog(
		slog.New(stallWatcher{Handler: slog.NewTextHandler(io.Discard, nil), stalled: stalled}),
		obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()},
	)
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(watchdog.Collectors()...)

	consumer, err := NewConsumer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), watchdog)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	processed := make(chan item, 1)
	err = Handle(consumer, func(_ context.Context, e *wrapperspb.StringValue) error {
		// The context is done after fifty milliseconds; the handler does
		// not look at it.
		<-release
		processed <- itemOf(e)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, item{"player-1", 1}))

	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()

	if loop := receive(t, stalled, "the watchdog to report the handler"); loop != watchdogLoop {
		t.Errorf("the stall was reported for the loop %q, want %q", loop, watchdogLoop)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || families[0].GetMetric()[0].GetCounter().GetValue() != 1 {
		t.Errorf("watchdog_stalls_total after one stall: %v", families)
	}

	// Let go, the handler returns and the message counts as processed.
	close(release)
	receive(t, processed, "the handler to return")
	stop()
	if err := receive(t, done, "the consumer to stop"); err != nil {
		t.Errorf("Run returned %v, want nil", err)
	}
}

// A partition is given up only after its workers have returned: a handler
// still at work on a partition that already belongs to another consumer
// would process a message twice at the same time.
//
// The handler here does not return when its context is cancelled; it returns
// when the test lets it. While it runs, Run must not return. That it does
// not is the one thing in this package a test can only watch for a while:
// there is no event for "nothing happened".
func TestStopWaitsForTheWorkers(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = testTimeout
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, item{"player-1", 1}))

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	consumer := start(t, cfg, func(context.Context, *wrapperspb.StringValue) error {
		started <- struct{}{}
		<-release
		return nil
	})
	receive(t, started, "the handler to be called")
	consumer.consumer.mu.Lock()
	p := consumer.consumer.partitions[topicPartition{topic, 0}]
	consumer.consumer.mu.Unlock()

	consumer.stopped = true
	consumer.cancel()
	// The consumer has begun to give the partition up.
	receive(t, p.ctx.Done(), "the consumer to stop the workers of the partition")
	select {
	case err := <-consumer.done:
		t.Fatalf("Run returned (%v) while a handler was still running", err)
	case <-consumer.signals.revoked:
		t.Fatal("the partition was given up while a handler was still running")
	case <-time.After(300 * time.Millisecond):
	}

	close(release)
	if err := receive(t, consumer.done, "the consumer to stop"); err != nil {
		t.Errorf("Run returned %v, want nil", err)
	}
	// The handler returned nil: its message is processed and committed.
	if committed, _ := committedOffset(ctx, t, cfg.Group, topic, 0); committed != 1 {
		t.Errorf("the committed offset is %d, want 1", committed)
	}
}

// A consumer stops in the time it is given also when Kafka does not answer:
// a service that is told to stop while its broker hangs must not hang with
// it. Left to itself, the client library tries to leave the group for half a
// minute.
func TestStopDoesNotWaitForASilentBroker(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.CommitTimeout = 500 * time.Millisecond
	newWriter(t).write(ctx, t, eventRecord(t, topic, 0, item{"player-1", 1}))

	processed := make(chan item, 1)
	consumer := prepare(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
		processed <- itemOf(e)
		return nil
	})
	silent := make(chan struct{})
	consumer.consumer.clientOptions = []kgo.Opt{silencedBy(silent)}
	consumer.run(t)
	// The consumer is in the group and reads.
	receive(t, processed, "the message to be processed")

	close(silent)
	started := time.Now()
	consumer.stop(t)
	// The time to leave the group, half a second here, and what the client
	// library takes to close its connections; nowhere near its half minute.
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("the consumer took %s to stop with a silent broker", elapsed)
	}
	if log := consumer.log.String(); !strings.Contains(log, "kafka group not left") {
		t.Errorf("the log does not tell that the group was not left:\n%s", log)
	}
}

// The same for a consumer that has never got as far as the group: its
// broker took the connection and said nothing.
func TestStopBeforeTheGroupIsJoined(t *testing.T) {
	address, connected := silentBroker(t)
	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{address}
	cfg.Group = "wallet"
	cfg.Topics = []string{"settlement.events"}
	cfg.CommitTimeout = 500 * time.Millisecond

	consumer := start(t, cfg, func(context.Context, *wrapperspb.StringValue) error { return nil })
	receive(t, connected, "the consumer to connect to the broker")

	started := time.Now()
	consumer.stop(t)
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("the consumer took %s to stop with a silent broker", elapsed)
	}
}
