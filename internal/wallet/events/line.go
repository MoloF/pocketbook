package events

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
	// watchdogLine names the line reader's turns to the watchdog.
	watchdogLine = "line-reader"
	// lineTurnTimeout is what one turn has: applying what one fetch
	// brought, a write to the dead-letter topic included.
	lineTurnTimeout = 10 * time.Second
	// The pauses between two tries of a write to the dead-letter topic.
	lineRetryMin = 100 * time.Millisecond
	lineRetryMax = 5 * time.Second
	// lineGroupPrefix starts an instance's consumer group; the rest is made
	// up at every start, so a group is never reused.
	lineGroupPrefix = "wallet-line-"
	// lineGroup names the reader in dlq_messages_total's label, for every
	// instance alike.
	lineGroup = "wallet-line"
	// lineLeaveTimeout is how long a stopping reader tries to leave its
	// group, the consumers' commit timeout: with Kafka away, a stop takes
	// this long and no more.
	lineLeaveTimeout = 5 * time.Second
)

// lineEventType is line.odds' one event.
var lineEventType = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())

// LineReader reads line.odds into the copy of the line.
//
// The copy lives in memory and is built anew at every start, so every
// instance reads every partition from its start, in a consumer group of its
// own that commits nothing. One goroutine applies each message in its
// partition's order and tells the copy how far it has come, which the
// copy's lag and readiness are counted by.
//
// A tombstone, a message without a value, takes its selection out of the
// copy. A message that is no state of the line goes to line.odds.dlq with
// its reason and is passed by, as kafkax's consumers do; one of a type the
// reader does not know, and a transaction's control record, is passed by.
type LineReader struct {
	brokers  []string
	sasl     kafkax.SASL
	topic    string
	line     *betting.Line
	logger   *slog.Logger
	watchdog *obs.Watchdog

	deadLetters *prometheus.CounterVec
	lag         prometheus.GaugeFunc
	selections  prometheus.GaugeFunc
}

// NewLineReader returns the reader of the topic into the copy.
func NewLineReader(
	brokers []string, sasl kafkax.SASL, topic string, line *betting.Line, logger *slog.Logger, watchdog *obs.Watchdog,
) (*LineReader, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, errors.New("the reader of the line needs the brokers and its topic")
	}
	return &LineReader{
		brokers:  brokers,
		sasl:     sasl,
		topic:    topic,
		line:     line,
		logger:   logger,
		watchdog: watchdog,
		// kafkax's dead-letter metric, with its name, help and labels: one
		// alert covers every reader.
		deadLetters: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "dlq_messages_total",
			Help:        "Messages sent to a dead-letter topic, by the topic they came from.",
			ConstLabels: prometheus.Labels{"group": lineGroup},
		}, []string{"topic"}),
		lag: prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "projection_lag_seconds",
			Help: "How far behind its topic a projection is: the time since the last message read of the partition furthest behind, " +
				"zero when the reader is at the end of every partition.",
			ConstLabels: prometheus.Labels{"projection": "line"},
		}, func() float64 { return line.Lag().Seconds() }),
		// The tombstones line-service writes bound what the copy holds.
		selections: prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "line_selections",
			Help: "Selections the copy of the line holds in memory.",
		}, func() float64 { return float64(line.Selections()) }),
	}, nil
}

// Collectors returns the reader's metrics and the copy's, which are read
// from it at every scrape.
func (r *LineReader) Collectors() []prometheus.Collector {
	return []prometheus.Collector{r.deadLetters, r.lag, r.selections}
}

// Run reads until ctx is cancelled. Nothing it runs into stops it: a Kafka
// that is away is asked again.
func (r *LineReader) Run(ctx context.Context) {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.brokers,
		SASL:         r.sasl,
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

	// The service takes bets once the copy has read up to the partitions'
	// ends as they are now.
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
func (r *LineReader) read(ctx context.Context, reader *kafkax.Reader, record *kgo.Record, highWatermark int64) {
	at := betting.Position{Partition: record.Partition, Offset: record.Offset, Written: record.Timestamp, End: highWatermark}
	if record.Attrs.IsControl() {
		r.line.Skip(at)
		return
	}
	switch kafkax.Header(record, kafkax.HeaderEventType) {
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

// deadLetter writes the message to its dead-letter topic with the reason. A
// failed write is tried again until it succeeds or ctx is cancelled: the
// messages after it wait, and the copy falls behind.
func (r *LineReader) deadLetter(ctx context.Context, reader *kafkax.Reader, record *kgo.Record, reason string) {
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
