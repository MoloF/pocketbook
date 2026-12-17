package realtime

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// leaveTimeout is how long a stopping reader tries to leave its group,
// eight tenths of REALTIME_SHUTDOWN_TIMEOUT when that is shorter: with Kafka
// away, a stop takes this time and no more.
const leaveTimeout = 5 * time.Second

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
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.brokers,
		Topics:       []string{r.topic},
		GroupPrefix:  lineGroupPrefix,
		From:         kafkax.FromStart,
		LeaveTimeout: r.leaveWithin,
	}, r.logger)
	if err != nil {
		r.logger.Error("the reader of the line did not start: the service shows no line", "error", err.Error())
		return
	}
	defer reader.Close()

	// The copy is ready once it has read up to the ends the partitions
	// have now.
	ends, err := reader.Ends(ctx)
	if err != nil {
		return
	}
	r.hub.line.StartFrom(ends[r.topic])
	reader.Run(ctx, r.fetched)
}

// fetched reads what one fetch brought: the whole fetch is one turn while
// the line is read back, and each message one turn of the hub after.
func (r *lineReader) fetched(fetches kgo.Fetches) {
	if r.hub.line.isReady() {
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			for _, record := range fetched.Records {
				r.readWatched(record, fetched.HighWatermark)
			}
		})
		return
	}
	end := r.watchdog.Begin(watchdogRestore, restoreTurnTimeout)
	defer end()
	fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
		for _, record := range fetched.Records {
			r.read(record, fetched.HighWatermark)
		}
	})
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
	switch kafkax.Header(record, kafkax.HeaderEventType) {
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
		"event_type", kafkax.Header(record, kafkax.HeaderEventType), "reason", reason, "error", err.Error())
}
