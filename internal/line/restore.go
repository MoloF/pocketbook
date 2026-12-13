package line

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogRestore is the name the turns of the reading back are watched
	// under.
	watchdogRestore = "line-restore"
	// restoreTurnTimeout is the time one turn has: applying what one fetch
	// brought.
	restoreTurnTimeout = 10 * time.Second
	// restoreFetchMaxWait is how long a broker holds a fetch that has
	// nothing to return: the default of the consumers (MEC-KAFKA).
	restoreFetchMaxWait = 500 * time.Millisecond
	// restoreFetchMaxBytes bounds what one fetch brings, of all the
	// partitions and of each: the records of a fetch are in memory at once,
	// and with the defaults of the client, 50 MB a fetch, the reading of a
	// topic not compacted yet took twice the memory of the service, which
	// the process kept after the reading. A quarter of a MiB reads the topic
	// as fast, and its memory does not grow with what the topic holds.
	restoreFetchMaxBytes = 256 << 10
	// The pauses between two tries to learn the ends of the partitions.
	restoreRetryMin = 100 * time.Millisecond
	restoreRetryMax = 5 * time.Second
	// restoreGroupPrefix starts the name of the consumer group of a
	// reading: the rest is made up at every start.
	restoreGroupPrefix = "line-restore-"
	// restoreLeaveTimeout is how long the reading tries to leave its group,
	// the commit timeout of the consumers.
	restoreLeaveTimeout = 5 * time.Second
)

// restore reads the line back from line.odds: every partition from its
// start to the end it has when the reading begins, the last state of every
// selection kept and a tombstone taking its selection out (MEC-LINE). It
// returns nil once it has read all of it, and the error of ctx when ctx is
// cancelled first; Kafka away is asked again.
//
// The service writes nothing to line.odds before the line is read back, so
// what is in the topic at the start is all there is.
func restore(ctx context.Context, brokers []string, topic string, line *Line, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog) error {
	return readBack(ctx, brokers, topic, now, logger, watchdog, func(record *kgo.Record, at time.Time) {
		restoreRecord(line, record, at, logger)
	})
}

// restoreDescriptions reads the descriptions of the matches back from
// feed.events, the same way and once the line is read back: the last
// description of every match by its version, a tombstone forgetting the
// description of a match the line does not have (DEC-100165). Without it a
// restarted service would have no description of a match until the feed
// described it again, which for a match being played may be never.
func restoreDescriptions(ctx context.Context, brokers []string, topic string, line *Line, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog) error {
	return readBack(ctx, brokers, topic, now, logger, watchdog, func(record *kgo.Record, at time.Time) {
		restoreDescriptionRecord(line, record, at, logger)
	})
}

// readBack reads a compacted topic from the start of every partition to the
// end it has when the reading begins, and hands every record but the
// control records to apply with the time of its fetch.
//
// The reading has a consumer group of its own, made up at every start and
// never reused, and commits nothing: a group without an offset starts at
// the beginning of the topic. It goes by its position in a partition: the
// offset after the last record it was given, a control record of a
// transaction included, so a partition ends where the broker says it does,
// whatever wrote it.
func readBack(ctx context.Context, brokers []string, topic string, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog, apply func(record *kgo.Record, at time.Time)) error {
	client, err := kgo.NewClient(restoreOptions(brokers, topic)...)
	if err != nil {
		return fmt.Errorf("the reader of %s: %w", topic, err)
	}
	defer func() {
		// The request to leave has a time of its own: with Kafka away the
		// client would keep trying it for half a minute. A group left
		// behind is removed by the broker once its session runs out.
		leaveCtx, cancel := context.WithTimeout(context.Background(), restoreLeaveTimeout)
		defer cancel()
		if err := client.LeaveGroupContext(leaveCtx); err != nil {
			logger.Warn("kafka group not left", "topic", topic, "error", err.Error())
		}
		client.Close()
	}()

	ends, err := partitionsToRead(ctx, kadm.NewClient(client), topic, logger)
	if err != nil {
		return err
	}
	read := map[int32]int64{}
	for len(ends) > 0 {
		fetches := client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		end := watchdog.Begin(watchdogRestore, restoreTurnTimeout)
		fetches.EachError(func(topic string, partition int32, err error) {
			logger.Error("kafka fetch failed", "topic", topic, "partition", partition, "error", err.Error())
		})
		at := now()
		fetches.EachRecord(func(record *kgo.Record) {
			read[record.Partition] = record.Offset + 1
			if !record.Attrs.IsControl() {
				apply(record, at)
			}
		})
		end()
		for partition, endOffset := range ends {
			if read[partition] >= endOffset {
				delete(ends, partition)
			}
		}
	}
	return nil
}

// restoreOptions are the options of the client that reads the line back: a
// group of its own that commits nothing, from the start of the topic, by
// the position with the control records, in fetches of restoreFetchMaxBytes.
func restoreOptions(brokers []string, topic string) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(restoreGroupPrefix + uuid.Must(uuid.NewV7()).String()),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(restoreFetchMaxWait),
		kgo.FetchMaxBytes(restoreFetchMaxBytes),
		kgo.FetchMaxPartitionBytes(restoreFetchMaxBytes),
		kgo.KeepControlRecords(),
	}
}

// restoreRecord keeps one record of line.odds in the line. A record that
// is no state of the line is skipped with a line of the level error: the
// service wrote it, and there is nothing else to do with it.
func restoreRecord(line *Line, record *kgo.Record, now time.Time, logger *slog.Logger) {
	var err error
	switch {
	case headerOf(record, kafkax.HeaderEventType) != lineUpdatedType:
		err = fmt.Errorf("the event type is %q", headerOf(record, kafkax.HeaderEventType))
	case record.Value == nil:
		err = line.restoreRemoval(string(record.Key))
	default:
		update := &linev1.LineUpdated{}
		if err = proto.Unmarshal(record.Value, update); err == nil {
			err = line.restoreState(update, now)
		}
	}
	if err != nil {
		logger.Error("a record of line.odds is no state of the line, it is skipped",
			"partition", record.Partition, "offset", record.Offset, "error", err.Error())
	}
}

// restoreDescriptionRecord keeps one record of feed.events. A record that is
// no description is skipped with a line of the level error: it will never
// be one, and the consumer of the feed has sent it to the dead-letter topic
// already.
func restoreDescriptionRecord(line *Line, record *kgo.Record, now time.Time, logger *slog.Logger) {
	var err error
	switch {
	case headerOf(record, kafkax.HeaderEventType) != eventDescribedType:
		err = fmt.Errorf("the event type is %q", headerOf(record, kafkax.HeaderEventType))
	case record.Value == nil:
		err = line.restoreDescriptionRemoval(string(record.Key))
	default:
		described := &feedv1.EventDescribed{}
		if err = proto.Unmarshal(record.Value, described); err == nil {
			err = line.restoreDescription(described, now)
		}
	}
	if err != nil {
		logger.Error("a record of feed.events is no description of a match, it is skipped",
			"partition", record.Partition, "offset", record.Offset, "error", err.Error())
	}
}

// partitionsToRead returns the end of every partition of the topic that
// has records: one whose start is its end holds nothing to read. It asks
// until Kafka answers, and returns the error of ctx when ctx is cancelled
// first.
func partitionsToRead(ctx context.Context, admin *kadm.Client, topic string, logger *slog.Logger) (map[int32]int64, error) {
	pause := restoreRetryMin
	for {
		ends, err := ask(ctx, admin, topic)
		if err == nil {
			return ends, nil
		}
		logger.Warn("the ends of the partitions are not known yet, the topic is not read back", "topic", topic, "error", err.Error())
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		pause = min(2*pause, restoreRetryMax)
	}
}

func ask(ctx context.Context, admin *kadm.Client, topic string) (map[int32]int64, error) {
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

// headerOf returns the value of the first header of the record with the
// given name, "" when the record has none.
func headerOf(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
