package events

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogRestore is the name the reading back's turns are watched
	// under.
	watchdogRestore = "line-restore"
	// restoreTurnTimeout is the time one turn has: applying what one fetch
	// brought.
	restoreTurnTimeout = 10 * time.Second
	// restoreGroupPrefix starts the name of a reading's consumer group: the
	// rest is made up at every start.
	restoreGroupPrefix = "line-restore-"
	// restoreLeaveTimeout is how long the reading tries to leave its group,
	// the consumers' commit timeout.
	restoreLeaveTimeout = 5 * time.Second
)

// The event-types of the topics read back: line.odds' tombstones carry
// LineUpdated's, feed.events' EventDescribed's.
var (
	lineUpdatedType    = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())
	eventDescribedType = string((&feedv1.EventDescribed{}).ProtoReflect().Descriptor().FullName())
)

// Restore reads the line back from lineTopic, then the matches'
// descriptions from eventsTopic. The line comes first: a description of a
// match the line has is kept, one of a match it does not have only while
// the feed may still bring its odds. It returns nil once it has read both,
// and ctx's error when ctx is cancelled first; Kafka away is asked again.
func Restore(
	ctx context.Context, brokers []string, sasl kafkax.SASL, lineTopic, eventsTopic string, l *line.Line, logger *slog.Logger, watchdog *obs.Watchdog,
) error {
	if err := restoreLine(ctx, brokers, sasl, lineTopic, l, time.Now, logger, watchdog); err != nil {
		return err
	}
	return restoreDescriptions(ctx, brokers, sasl, eventsTopic, l, time.Now, logger, watchdog)
}

// restoreLine reads the line back from line.odds: every partition from its
// start to the end it has when the reading begins, the last state of every
// selection kept and a tombstone taking its selection out.
//
// The service writes nothing to line.odds before the line is read back, so
// what is in the topic at the start is all there is.
func restoreLine(
	ctx context.Context, brokers []string, sasl kafkax.SASL, topic string, l *line.Line, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog,
) error {
	return readBack(ctx, brokers, sasl, topic, now, logger, watchdog, func(record *kgo.Record, at time.Time) {
		restoreRecord(l, record, at, logger)
	})
}

// restoreDescriptions reads the matches' descriptions back from
// feed.events the same way: the last description of every match by its
// version, a tombstone forgetting the description of a match the line does
// not have. Without it a restarted service would have no description of a
// match until the feed described it again, which for a match being played
// may be never.
func restoreDescriptions(
	ctx context.Context, brokers []string, sasl kafkax.SASL, topic string, l *line.Line, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog,
) error {
	return readBack(ctx, brokers, sasl, topic, now, logger, watchdog, func(record *kgo.Record, at time.Time) {
		restoreDescriptionRecord(l, record, at, logger)
	})
}

// readBack reads a compacted topic from each partition's start to its end
// when the reading begins, in a group of its own that commits nothing, and
// hands every record but the control records to apply, with its fetch's
// time.
func readBack(
	ctx context.Context, brokers []string, sasl kafkax.SASL, topic string, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog,
	apply func(record *kgo.Record, at time.Time),
) error {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      brokers,
		SASL:         sasl,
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

// restoreRecord keeps one record of line.odds in the line. A record that is
// no state of the line is skipped with a line of the level error: the
// service wrote it, and there is nothing else to do with it.
func restoreRecord(l *line.Line, record *kgo.Record, now time.Time, logger *slog.Logger) {
	var err error
	switch {
	case kafkax.Header(record, kafkax.HeaderEventType) != lineUpdatedType:
		err = fmt.Errorf("the event type is %q", kafkax.Header(record, kafkax.HeaderEventType))
	case record.Value == nil:
		err = l.RestoreRemoval(string(record.Key))
	default:
		update := &linev1.LineUpdated{}
		if err = proto.Unmarshal(record.Value, update); err == nil {
			err = l.RestoreState(update, now)
		}
	}
	if err != nil {
		logger.Error("a record of line.odds is no state of the line, it is skipped",
			"partition", record.Partition, "offset", record.Offset, "error", err.Error())
	}
}

// restoreDescriptionRecord keeps one record of feed.events. A record that
// is no description is skipped with a line of the level error: it will
// never be one, and the feed's consumer has sent it to the dead-letter
// topic already.
func restoreDescriptionRecord(l *line.Line, record *kgo.Record, now time.Time, logger *slog.Logger) {
	var err error
	switch {
	case kafkax.Header(record, kafkax.HeaderEventType) != eventDescribedType:
		err = fmt.Errorf("the event type is %q", kafkax.Header(record, kafkax.HeaderEventType))
	case record.Value == nil:
		err = l.RestoreDescriptionRemoval(string(record.Key))
	default:
		described := &feedv1.EventDescribed{}
		if err = proto.Unmarshal(record.Value, described); err == nil {
			err = l.RestoreDescription(described, now)
		}
	}
	if err != nil {
		logger.Error("a record of feed.events is no description of a match, it is skipped",
			"partition", record.Partition, "offset", record.Offset, "error", err.Error())
	}
}
