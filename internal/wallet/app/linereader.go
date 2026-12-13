package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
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
	// lineFetchMaxWait is how long a broker holds a fetch that has nothing
	// to return: the default of the consumers (MEC-KAFKA).
	lineFetchMaxWait = 500 * time.Millisecond
	// lineFetchMaxBytes bounds what one fetch brings, of all the partitions
	// and of each: the records of a fetch are in memory at once. With the
	// defaults of the client, 50 MB a fetch, the reading of line.odds from
	// its start at every start took twice the memory of the service, which
	// the process kept; a quarter of a MiB reads as fast, and the memory
	// does not grow with what the topic holds.
	lineFetchMaxBytes = 256 << 10
	// The pauses between two tries to learn the ends of the partitions, and
	// between two tries of a write to the dead-letter topic.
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
	client, err := kgo.NewClient(lineReaderOptions(r.brokers, r.topic)...)
	if err != nil {
		r.logger.Error("the reader of the line did not start: the service takes no bets", "error", err.Error())
		return
	}
	defer func() {
		// The request to leave is given a time of its own: with Kafka away,
		// the client would keep trying it for half a minute. A group left
		// behind is removed by the broker once its session runs out.
		leaveCtx, cancel := context.WithTimeout(context.Background(), lineLeaveTimeout)
		defer cancel()
		if err := client.LeaveGroupContext(leaveCtx); err != nil {
			r.logger.Warn("kafka group not left", "group", lineGroup, "error", err.Error())
		}
		client.Close()
	}()

	if !r.findStart(ctx, client) {
		return
	}
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		end := r.watchdog.Begin(watchdogLine, lineTurnTimeout)
		fetches.EachError(func(topic string, partition int32, err error) {
			r.logger.Error("kafka fetch failed", "group", lineGroup, "topic", topic, "partition", partition, "error", err.Error())
		})
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			for _, record := range fetched.Records {
				r.read(ctx, client, record, fetched.HighWatermark)
			}
		})
		end()
	}
}

// lineReaderOptions are the options of the client of the reader: a group of
// its own that commits nothing, from the start of the topic, in fetches of
// lineFetchMaxBytes.
func lineReaderOptions(brokers []string, topic string) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(lineGroupPrefix + uuid.Must(uuid.NewV7()).String()),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(lineFetchMaxWait),
		kgo.FetchMaxBytes(lineFetchMaxBytes),
		kgo.FetchMaxPartitionBytes(lineFetchMaxBytes),
		// The control records of transactions come too: they move the
		// position of the reader, and the copy is ready by its position.
		kgo.KeepControlRecords(),
	}
}

// findStart gives the copy the ends the partitions have now, the ones it
// has to read up to before the service takes bets. It asks until Kafka
// answers, and returns false only when ctx is cancelled first.
func (r *lineReader) findStart(ctx context.Context, client *kgo.Client) bool {
	admin := kadm.NewClient(client)
	pause := lineRetryMin
	for {
		ends, err := partitionsToRead(ctx, admin, r.topic)
		if err == nil {
			r.line.StartFrom(ends)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		r.logger.Warn("the ends of the partitions of the line are not known yet, the service takes no bets", "topic", r.topic, "error", err.Error())
		if !sleep(ctx, pause) {
			return false
		}
		pause = min(2*pause, lineRetryMax)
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

// read applies one message to the copy, or passes it by.
func (r *lineReader) read(ctx context.Context, client *kgo.Client, record *kgo.Record, highWatermark int64) {
	at := betting.Position{Partition: record.Partition, Offset: record.Offset, Written: record.Timestamp, End: highWatermark}
	if record.Attrs.IsControl() {
		r.line.Skip(at)
		return
	}
	eventType := header(record, kafkax.HeaderEventType)
	switch eventType {
	case lineEventType:
	case "":
		r.line.Skip(at)
		r.deadLetter(ctx, client, record, "the message has no "+kafkax.HeaderEventType+" header")
		return
	default:
		// A new event of the topic is nothing to a reader that does not
		// know it.
		r.line.Skip(at)
		return
	}

	if record.Value == nil {
		if err := r.line.Remove(string(record.Key), at); err != nil {
			r.deadLetter(ctx, client, record, err.Error())
		}
		return
	}
	update := &linev1.LineUpdated{}
	if err := proto.Unmarshal(record.Value, update); err != nil {
		r.line.Skip(at)
		r.deadLetter(ctx, client, record, fmt.Sprintf("decode %s: %v", lineEventType, err))
		return
	}
	if err := r.line.Apply(update, at); err != nil {
		r.deadLetter(ctx, client, record, err.Error())
	}
}

// deadLetter writes the message to the dead-letter topic of the topic, with
// its key, its value and its headers and one more header, the reason. A
// write that failed is tried again, until it succeeds or ctx is cancelled:
// the messages after it wait, and the copy falls behind.
func (r *lineReader) deadLetter(ctx context.Context, client *kgo.Client, record *kgo.Record, reason string) {
	deadLetter := &kgo.Record{
		Topic:   record.Topic + kafkax.DLQSuffix,
		Key:     record.Key,
		Value:   record.Value,
		Headers: append(slices.Clone(record.Headers), kgo.RecordHeader{Key: kafkax.HeaderDLQReason, Value: []byte(reason)}),
	}
	pause := lineRetryMin
	for {
		writeCtx, cancel := context.WithTimeout(ctx, lineTurnTimeout)
		err := client.ProduceSync(writeCtx, deadLetter).FirstErr()
		cancel()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("a message of the line not written to its dead-letter topic, it is tried again",
			"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err.Error())
		if !sleep(ctx, pause) {
			return
		}
		pause = min(2*pause, lineRetryMax)
	}
	r.deadLetters.WithLabelValues(record.Topic).Inc()
	r.logger.Error("kafka message sent to the dead-letter topic",
		"group", lineGroup, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset,
		"event_type", header(record, kafkax.HeaderEventType), "reason", reason)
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
