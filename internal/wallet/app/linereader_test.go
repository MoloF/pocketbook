package app

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// The reader of the line against a broker: what line-service writes to
// line.odds since RM-0006, tombstones, and what a transactional writer would
// leave at the end of a partition, a control record (DEC-100115).

// readyWithin is how long a reader may take to read a topic of a few
// messages up to its end.
const readyWithin = 20 * time.Second

// startLineReader reads the topic into a new copy of the line until the test
// ends.
func startLineReader(t *testing.T, topic string) (*betting.Line, *lineReader) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	line := betting.NewLine(5*time.Second, time.Now)
	reader, err := newLineReader(theStand.KafkaBrokers(t), topic, line, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reader.run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return line, reader
}

// waitReady fails the test when the copy is not ready within readyWithin.
func waitReady(t *testing.T, line *betting.Line, what string) {
	t.Helper()
	select {
	case <-line.Ready():
	case <-time.After(readyWithin):
		t.Fatalf("the copy of the line is not ready %s after %s", what, readyWithin)
	}
}

func stateOf(selection uuid.UUID, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope:     envelopeOf(version, ""),
		SelectionId:  selection.String(),
		Odds:         "1.85",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
	}
}

// A tombstone takes its selection out of the copy. It is no message the
// reader cannot read: nothing goes to the dead-letter topic.
func TestLineReaderTakesATombstoneForARemoval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	topic := theStand.NewTopic(ctx, t, 1)
	theStand.CreateTopic(ctx, t, topic+kafkax.DLQSuffix, 1)

	removed, kept := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	publish(t, topic, removed.String(), stateOf(removed, 1))
	publish(t, topic, kept.String(), stateOf(kept, 1))
	// No payload: kafkax writes a record with no value.
	publishRaw(t, topic, removed.String(), lineEventType, nil)

	line, reader := startLineReader(t, topic)
	waitReady(t, line, "with a tombstone last")
	if got := line.Selections(); got != 1 {
		t.Errorf("the copy holds %d selections, want 1: the one without a tombstone", got)
	}
	if got := testutil.ToFloat64(reader.deadLetters.WithLabelValues(topic)); got != 0 {
		t.Errorf("dlq_messages_total = %v, want 0: a tombstone is no message the reader cannot read", got)
	}
	if got := recordsOf(ctx, t, topic+kafkax.DLQSuffix); got != 0 {
		t.Errorf("the dead-letter topic holds %d messages, want none", got)
	}
}

// A transactional writer ends its transaction with a control record, the
// last record of the partition. The reader is given it (KeepControlRecords)
// and the copy is ready by its position; without the option the reader
// would never reach the end, and the service would never take bets.
func TestLineReaderIsReadyAfterATransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	topic := theStand.NewTopic(ctx, t, 1)

	writer, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.TransactionalID("line-test-"+uuid.Must(uuid.NewV7()).String()),
		kgo.DefaultProduceTopic(topic),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	selection := uuid.Must(uuid.NewV7())
	for version := int64(1); version <= 2; version++ {
		value, err := proto.Marshal(stateOf(selection, version))
		if err != nil {
			t.Fatal(err)
		}
		record := &kgo.Record{Key: []byte(selection.String()), Value: value,
			Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineEventType)}}}
		if err := writer.ProduceSync(ctx, record).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	// Two states and the marker of the commit, which the coordinator of the
	// transaction writes a moment after the commit has returned.
	waitFor(t, "the marker of the commit at the end of the partition", func() bool { return recordsOf(ctx, t, topic) == 3 })

	line, _ := startLineReader(t, topic)
	waitReady(t, line, "with a control record last")
	if got := line.Selections(); got != 1 {
		t.Errorf("the copy holds %d selections, want 1", got)
	}
}

// Compaction leaves gaps in a partition and removes what a tombstone
// replaced, and the tombstone itself is the last record. The copy is ready
// by its position all the same, without the selection of the tombstone.
func TestLineReaderIsReadyWhenATombstoneEndsACompactedPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// Segments roll after 100 ms and are compacted as soon as the cleaner
	// comes to them; a tombstone is not kept once its segment is cleaned.
	topic := theStand.NewTopicWith(ctx, t, 1, map[string]string{
		"cleanup.policy":            "compact",
		"segment.ms":                "100",
		"min.cleanable.dirty.ratio": "0.01",
		"delete.retention.ms":       "0",
	})

	removed, kept := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	publish(t, topic, removed.String(), stateOf(removed, 1))
	publish(t, topic, removed.String(), stateOf(removed, 2))
	publish(t, topic, kept.String(), stateOf(kept, 1))
	// The next record opens a new segment, and the one with the three
	// states can be cleaned.
	time.Sleep(300 * time.Millisecond)
	publishRaw(t, topic, removed.String(), lineEventType, nil)

	// The cleaner of the broker looks for work every 15 s.
	deadline := time.Now().Add(2 * time.Minute)
	for countRecords(ctx, t, topic) == 4 {
		if time.Now().After(deadline) {
			t.Fatal("the topic was not compacted within 2 minutes")
		}
		time.Sleep(time.Second)
	}

	line, _ := startLineReader(t, topic)
	waitReady(t, line, "with a compacted partition and a tombstone last")
	if got := line.Selections(); got != 1 {
		t.Errorf("the copy holds %d selections, want 1: the one without a tombstone", got)
	}
}

// recordsOf returns the end of the one partition of the topic: how many
// records were written to it, control records included.
func recordsOf(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	end, _ := ends.Lookup(topic, 0)
	return end.Offset
}

// countRecords reads the one partition of the topic from its start to its
// end and counts the records that are there now.
func countRecords(ctx context.Context, t *testing.T, topic string) int {
	t.Helper()
	end := recordsOf(ctx, t, topic)
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	count := 0
	for {
		fetches := client.PollFetches(readCtx)
		if readCtx.Err() != nil {
			t.Fatalf("%s was not read to its end %d within 10 s", topic, end)
		}
		for _, record := range fetches.Records() {
			count++
			if record.Offset+1 >= end {
				return count
			}
		}
	}
}

// The reader of the line fetches a quarter of a MiB at a time, of all the
// partitions and of each, and gets the control records: with the defaults
// of the client, 50 MB a fetch, reading line.odds from its start took twice
// the memory of the service, which the process kept.
func TestLineReaderFetchesLittleAtATime(t *testing.T) {
	client, err := kgo.NewClient(lineReaderOptions([]string{"localhost:9092"}, "line.odds")...)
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
			t.Errorf("%s of the reader of the line = %v, want %v", tt.name, got, tt.want)
		}
	}
}
