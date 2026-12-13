package realtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// The limits of the two readers of Kafka of an instance (PR-100255). Each is
// a client of its own; neither writes, neither commits.
const (
	// fetchMaxWait is how long a broker holds a fetch that has nothing to
	// return: the default of the consumers (MEC-KAFKA).
	fetchMaxWait = 500 * time.Millisecond
	// fetchMaxBytes bounds what one fetch brings, of all the partitions and
	// of each, as for the readers of the line of wallet-service and of
	// line-service: the records of a fetch are in memory at once.
	fetchMaxBytes = 256 << 10
	// leaveTimeout is how long a stopping reader tries to leave its group,
	// eight tenths of REALTIME_SHUTDOWN_TIMEOUT when that is shorter: with
	// Kafka away, a stop takes this time and no more.
	leaveTimeout = 5 * time.Second
	// The pauses between two tries to learn the ends of the partitions.
	retryMin = 100 * time.Millisecond
	retryMax = 5 * time.Second
)

// The loops the watchdog watches (PRA-STAB-WATCHDOG): one fetch of the line
// while it is read back, then one message of the line applied and sent to
// the subscribers, and one fetch of the personal events.
const (
	watchdogRestore = "realtime-restore"
	watchdogHub     = "realtime-hub"
	watchdogEvents  = "realtime-events"
	// restoreTurnTimeout and eventsTurnTimeout are the time one fetch has;
	// hubTurnTimeout the time one message has. Nothing in them waits for a
	// client or for Kafka.
	restoreTurnTimeout = 10 * time.Second
	eventsTurnTimeout  = 10 * time.Second
	hubTurnTimeout     = time.Second
)

// lineGroupPrefix starts the name of the consumer group of the line of an
// instance: the rest is made up at every start, so that a group is never
// reused.
const lineGroupPrefix = "realtime-line-"

// lineEventType is the one event of line.odds.
var lineEventType = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())

// lineReader reads line.odds into the hub.
//
// Every instance reads every partition of the topic from its start, at every
// start: the copy lives in memory and is built anew. So every instance has a
// consumer group of its own, made up at the start and never reused, and
// commits nothing. One goroutine reads the partitions and applies each
// message in the order of its partition.
//
// A tombstone takes its selection out. A message that is no state of the
// line is skipped and counted, with no dead-letter topic: every instance
// would write each one again (PR-100255). A message of a type the reader
// does not know, and a control record of a transaction, is passed by.
type lineReader struct {
	brokers  []string
	topic    string
	hub      *hub
	logger   *slog.Logger
	watchdog *obs.Watchdog
	skipped  *prometheus.CounterVec
	// hubTurn is the time one message has, hubTurnTimeout but in a test of
	// the watchdog.
	hubTurn time.Duration
	// leaveWithin is the time the reader has to leave its group at the stop.
	leaveWithin time.Duration
}

// run reads until ctx is cancelled. Nothing it runs into stops it: a Kafka
// that is away is asked again.
func (r *lineReader) run(ctx context.Context) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(r.brokers...),
		kgo.ConsumerGroup(lineGroupPrefix+uuid.Must(uuid.NewV7()).String()),
		kgo.ConsumeTopics(r.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(fetchMaxBytes),
		// The control records of transactions come too: they move the
		// position of the reader, and the copy is ready by its position.
		kgo.KeepControlRecords(),
	)
	if err != nil {
		r.logger.Error("the reader of the line did not start: the service shows no line", "error", err.Error())
		return
	}
	defer leave(client, r.leaveWithin, r.logger)

	if !r.findStart(ctx, client) {
		return
	}
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			r.logger.Error("kafka fetch failed", "topic", topic, "partition", partition, "error", err.Error())
		})
		if r.hub.line.isReady() {
			fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
				for _, record := range fetched.Records {
					r.readWatched(record, fetched.HighWatermark)
				}
			})
			continue
		}
		end := r.watchdog.Begin(watchdogRestore, restoreTurnTimeout)
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			for _, record := range fetched.Records {
				r.read(record, fetched.HighWatermark)
			}
		})
		end()
	}
}

// leave leaves the group of the client and closes it. The request to leave
// is given a time of its own: with Kafka away, the client would keep trying
// it for half a minute. A group left behind is removed by the broker once
// its session runs out.
func leave(client *kgo.Client, within time.Duration, logger *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	if err := client.LeaveGroupContext(ctx); err != nil {
		logger.Warn("kafka group not left", "error", err.Error())
	}
	client.Close()
}

// findStart gives the copy the ends the partitions have now, the ones it has
// to read up to before the service is ready. It asks until Kafka answers,
// and returns false only when ctx is cancelled first.
func (r *lineReader) findStart(ctx context.Context, client *kgo.Client) bool {
	admin := kadm.NewClient(client)
	pause := retryMin
	for {
		ends, err := partitionsToRead(ctx, admin, r.topic)
		if err == nil {
			r.hub.line.StartFrom(ends)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		r.logger.Warn("the ends of the partitions of the line are not known yet", "topic", r.topic, "error", err.Error())
		if !sleep(ctx, pause) {
			return false
		}
		pause = min(2*pause, retryMax)
	}
}

// partitionsToRead returns the end of every partition of the topic that has
// messages: one whose start is its end holds nothing to read.
func partitionsToRead(ctx context.Context, admin *kadm.Client, topic string) (map[int32]int64, error) {
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("the starts of the partitions: %w", err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("the ends of the partitions: %w", err)
	}
	if len(ends[topic]) == 0 {
		return nil, fmt.Errorf("the topic %s has no partitions", topic)
	}
	toRead := map[int32]int64{}
	for partition, end := range ends[topic] {
		start, found := starts.Lookup(topic, partition)
		if !found || end.Offset > start.Offset {
			toRead[partition] = end.Offset
		}
	}
	return toRead, nil
}

// readWatched reads one message of the line once it is read back: applying
// it and sending its deltas is one turn of the hub the watchdog watches.
func (r *lineReader) readWatched(record *kgo.Record, highWatermark int64) {
	end := r.watchdog.Begin(watchdogHub, r.hubTurn)
	defer end()
	r.read(record, highWatermark)
}

// read applies one message to the line, or passes it by.
func (r *lineReader) read(record *kgo.Record, highWatermark int64) {
	at := Position{Partition: record.Partition, Offset: record.Offset, Written: record.Timestamp, End: highWatermark}
	if record.Attrs.IsControl() {
		r.hub.line.skip(at)
		return
	}
	switch header(record, kafkax.HeaderEventType) {
	case lineEventType:
	case "":
		r.hub.line.skip(at)
		r.skip(record, reasonNoEventType, errors.New("the message has no "+kafkax.HeaderEventType+" header"))
		return
	default:
		// A new event of the topic is nothing to a reader that does not
		// know it.
		r.hub.line.skip(at)
		return
	}

	if record.Value == nil {
		if err := r.hub.applyTombstone(string(record.Key), at); err != nil {
			r.skip(record, reasonInvalid, err)
		}
		return
	}
	update := &linev1.LineUpdated{}
	if err := proto.Unmarshal(record.Value, update); err != nil {
		r.hub.line.skip(at)
		r.skip(record, reasonUndecodable, err)
		return
	}
	if err := r.hub.applyState(update, at); err != nil {
		r.skip(record, reasonInvalid, err)
	}
}

func (r *lineReader) skip(record *kgo.Record, reason string, err error) {
	skipMessage(r.skipped, r.logger, record, reason, err)
}

// The reasons a message is skipped with, the label reason of
// realtime_messages_skipped_total.
const (
	reasonNoEventType = "no_event_type"
	reasonUndecodable = "undecodable"
	reasonInvalid     = "invalid"
)

func newSkippedCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "realtime_messages_skipped_total",
		Help: "Messages of Kafka the service could not use and passed by, by topic and reason: no_event_type, undecodable, invalid.",
	}, []string{"topic", "reason"})
}

// skipMessage counts a message passed by and writes one line about it: where
// it was and why, and nothing of its body, which may carry amounts.
func skipMessage(skipped *prometheus.CounterVec, logger *slog.Logger, record *kgo.Record, reason string, err error) {
	skipped.WithLabelValues(record.Topic, reason).Inc()
	logger.Error("kafka message skipped",
		"topic", record.Topic, "partition", record.Partition, "offset", record.Offset,
		"event_type", header(record, kafkax.HeaderEventType), "reason", reason, "error", err.Error())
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

// sleep waits for d and reports true, or false when ctx is done first.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
