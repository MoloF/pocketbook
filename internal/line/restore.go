package line

import (
	"context"
	"fmt"
	"log/slog"
	"time"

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
// end it has when the reading begins, in a group of its own that commits
// nothing, and hands every record but the control records to apply with the
// time of its fetch.
func readBack(ctx context.Context, brokers []string, topic string, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog, apply func(record *kgo.Record, at time.Time)) error {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      brokers,
		Topics:       []string{topic},
		GroupPrefix:  restoreGroupPrefix,
		From:         kafkax.FromStart,
		LeaveTimeout: restoreLeaveTimeout,
	}, logger)
	if err != nil {
		return fmt.Errorf("the reader of %s: %w", topic, err)
	}
	defer reader.Close()
	return reader.ReadToEnds(ctx, func(fetches kgo.Fetches) {
		end := watchdog.Begin(watchdogRestore, restoreTurnTimeout)
		defer end()
		at := now()
		fetches.EachRecord(func(record *kgo.Record) {
			if !record.Attrs.IsControl() {
				apply(record, at)
			}
		})
	})
}

// restoreRecord keeps one record of line.odds in the line. A record that
// is no state of the line is skipped with a line of the level error: the
// service wrote it, and there is nothing else to do with it.
func restoreRecord(line *Line, record *kgo.Record, now time.Time, logger *slog.Logger) {
	var err error
	switch {
	case kafkax.Header(record, kafkax.HeaderEventType) != lineUpdatedType:
		err = fmt.Errorf("the event type is %q", kafkax.Header(record, kafkax.HeaderEventType))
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
	case kafkax.Header(record, kafkax.HeaderEventType) != eventDescribedType:
		err = fmt.Errorf("the event type is %q", kafkax.Header(record, kafkax.HeaderEventType))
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
