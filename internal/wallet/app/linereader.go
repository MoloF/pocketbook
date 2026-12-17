package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogLine is the name the turns of the reader of the line are
	// watched under.
	watchdogLine = "line-reader"
	// lineTurnTimeout is the time one turn has: applying what one fetch
	// brought, a write to the dead-letter topic included.
	lineTurnTimeout = 10 * time.Second
	// The pauses between two tries of a write to the dead-letter topic.
	lineRetryMin = 100 * time.Millisecond
	lineRetryMax = 5 * time.Second
	// lineGroupPrefix starts the name of the consumer group of an instance:
	// the rest is made up at every start, so that a group is never reused.
	lineGroupPrefix = "wallet-line-"
	// lineGroup names the reader in the label of dlq_messages_total, for
	// all the instances alike.
	lineGroup = "wallet-line"
	// lineLeaveTimeout is how long a stopping reader tries to leave its
	// group, the commit timeout of the consumers: with Kafka away, a stop
	// takes this time and no more.
	lineLeaveTimeout = 5 * time.Second
)

// lineEventType is the one event of line.odds.
var lineEventType = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())

// lineReader reads line.odds into the copy of the line.
//
// Every instance of the service reads every partition of the topic from its
// start, at every start: the copy lives in memory and is built anew. So every
// instance has a consumer group of its own (MEC-KAFKA), made up at the start
// and never reused, and commits nothing: a group that has no offset starts
// at the beginning of the topic. One goroutine reads the partitions and
// applies each message in the order of its partition. It tells the copy how
// far it has come in every partition, which is what the lag of the copy and
// its readiness are counted from.
//
// A tombstone, a message of the line with no value, takes its selection out
// of the copy. A message that is no state of the line goes to line.odds.dlq
// with its reason and is passed by, as the consumers of kafkax do; a message
// of a type the reader does not know, and a control record of a
// transaction, is passed by.
type lineReader struct {
	brokers  []string
	topic    string
	line     *betting.Line
	logger   *slog.Logger
	watchdog *obs.Watchdog

	deadLetters *prometheus.CounterVec
}

func newLineReader(brokers []string, topic string, line *betting.Line, logger *slog.Logger, watchdog *obs.Watchdog) (*lineReader, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, errors.New("the reader of the line needs the brokers and its topic")
	}
	return &lineReader{
		brokers:  brokers,
		topic:    topic,
		line:     line,
		logger:   logger,
		watchdog: watchdog,
		// The metric of the dead letters of kafkax, with the same name, help
		// and labels: one alert covers every reader.
		deadLetters: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "dlq_messages_total",
			Help:        "Messages sent to a dead-letter topic, by the topic they came from.",
			ConstLabels: prometheus.Labels{"group": lineGroup},
		}, []string{"topic"}),
	}, nil
}

func (r *lineReader) collectors() []prometheus.Collector {
	return []prometheus.Collector{r.deadLetters}
}

// run reads until ctx is cancelled. Nothing it runs into stops it: a Kafka
// that is away is asked again.
func (r *lineReader) run(ctx context.Context) {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.brokers,
		Topics:       []string{r.topic},
		GroupPrefix:  lineGroupPrefix,
		From:         kafkax.FromStart,
		LeaveTimeout: lineLeaveTimeout,
	}, r.logger)
	if err != nil {
		r.logger.Error("the reader of the line did not start: the service takes no bets", "error", err.Error())
		return
	}
	defer reader.Close()

	// The service takes bets once the copy has read up to the ends the
	// partitions have now.
	ends, err := reader.Ends(ctx)
	if err != nil {
		return
	}
	r.line.StartFrom(ends[r.topic])
	reader.Run(ctx, func(fetches kgo.Fetches) {
		end := r.watchdog.Begin(watchdogLine, lineTurnTimeout)
		defer end()
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			for _, record := range fetched.Records {
				r.read(ctx, reader, record, fetched.HighWatermark)
			}
		})
	})
}

// read applies one message to the copy, or passes it by.
func (r *lineReader) read(ctx context.Context, reader *kafkax.Reader, record *kgo.Record, highWatermark int64) {
	at := betting.Position{Partition: record.Partition, Offset: record.Offset, Written: record.Timestamp, End: highWatermark}
	if record.Attrs.IsControl() {
		r.line.Skip(at)
		return
	}
	eventType := kafkax.Header(record, kafkax.HeaderEventType)
	switch eventType {
	case lineEventType:
	case "":
		r.line.Skip(at)
		r.deadLetter(ctx, reader, record, "the message has no "+kafkax.HeaderEventType+" header")
		return
	default:
		// A new event of the topic is nothing to a reader that does not
		// know it.
		r.line.Skip(at)
		return
	}

	if record.Value == nil {
		if err := r.line.Remove(string(record.Key), at); err != nil {
			r.deadLetter(ctx, reader, record, err.Error())
		}
		return
	}
	update := &linev1.LineUpdated{}
	if err := proto.Unmarshal(record.Value, update); err != nil {
		r.line.Skip(at)
		r.deadLetter(ctx, reader, record, fmt.Sprintf("decode %s: %v", lineEventType, err))
		return
	}
	if err := r.line.Apply(update, at); err != nil {
		r.deadLetter(ctx, reader, record, err.Error())
	}
}

// deadLetter writes the message to its topic's dead-letter topic, with the
// reason. A write that failed is tried again, until it succeeds or ctx is
// cancelled: the messages after it wait, and the copy falls behind.
func (r *lineReader) deadLetter(ctx context.Context, reader *kafkax.Reader, record *kgo.Record, reason string) {
	pauses := kafkax.NewBackoff(lineRetryMin, lineRetryMax, 0)
	for {
		writeCtx, cancel := context.WithTimeout(ctx, lineTurnTimeout)
		err := reader.DeadLetter(writeCtx, record, reason)
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("a message of the line not written to its dead-letter topic, it is tried again",
			"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err.Error())
		if !pauses.Wait(ctx) {
			return
		}
	}
	r.deadLetters.WithLabelValues(record.Topic).Inc()
	r.logger.Error("kafka message sent to the dead-letter topic",
		"group", lineGroup, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset,
		"event_type", kafkax.Header(record, kafkax.HeaderEventType), "reason", reason)
}
