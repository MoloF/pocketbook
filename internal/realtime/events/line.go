package events

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// lineGroupPrefix starts the name of an instance's line group: the rest is
// made up at every start, so a group is never reused.
const lineGroupPrefix = "realtime-line-"

// lineEventType is line.odds' one event.
var lineEventType = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())

// LineReader reads line.odds into the copy of the line and the hub.
//
// The copy lives in memory and is built anew at every start, so every
// instance reads every partition from its start, in a consumer group of its
// own that commits nothing. One goroutine applies each message in its
// partition's order.
//
// A tombstone takes its selection out. A message that is no state of the line
// is skipped and counted; one of a type the reader does not know, and a
// transaction's control record, is passed by.
type LineReader struct {
	cfg      Config
	line     *line.Line
	hub      *hub.Hub
	skipped  *prometheus.CounterVec
	logger   *slog.Logger
	watchdog *obs.Watchdog
	// hubTurn is the time one message has: hubTurnTimeout, shorter in a
	// watchdog test.
	hubTurn time.Duration
}

// NewLineReader returns the line's reader into its copy and the hub.
func NewLineReader(cfg Config, l *line.Line, h *hub.Hub, skipped *prometheus.CounterVec, logger *slog.Logger, watchdog *obs.Watchdog) *LineReader {
	return &LineReader{cfg: cfg, line: l, hub: h, skipped: skipped, logger: logger, watchdog: watchdog, hubTurn: hubTurnTimeout}
}

// Run reads until ctx is cancelled. Nothing it runs into stops it: a Kafka
// that is away is asked again.
func (r *LineReader) Run(ctx context.Context) {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.cfg.Brokers,
		SASL:         r.cfg.SASL,
		Topics:       []string{r.cfg.LineTopic},
		GroupPrefix:  lineGroupPrefix,
		From:         kafkax.FromStart,
		LeaveTimeout: r.cfg.LeaveWithin,
	}, r.logger)
	if err != nil {
		r.logger.Error("the reader of the line did not start: the service shows no line", "error", err.Error())
		return
	}
	defer reader.Close()

	// The copy is ready once it has read up to the ends the partitions have
	// now.
	ends, err := reader.Ends(ctx)
	if err != nil {
		return
	}
	r.line.StartFrom(ends[r.cfg.LineTopic])
	reader.Run(ctx, r.fetched)
}

// fetched reads what one fetch brought: the whole fetch is one turn while the
// line is read back, and each message one turn of the hub after.
func (r *LineReader) fetched(fetches kgo.Fetches) {
	if r.line.IsReady() {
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
func (r *LineReader) readWatched(record *kgo.Record, highWatermark int64) {
	end := r.watchdog.Begin(watchdogHub, r.hubTurn)
	defer end()
	r.read(record, highWatermark)
}

// read applies one message to the line, or passes it by.
func (r *LineReader) read(record *kgo.Record, highWatermark int64) {
	at := line.Position{Partition: record.Partition, Offset: record.Offset, Written: record.Timestamp, End: highWatermark}
	if record.Attrs.IsControl() {
		r.line.Skip(at)
		return
	}
	switch kafkax.Header(record, kafkax.HeaderEventType) {
	case lineEventType:
	case "":
		r.line.Skip(at)
		r.skip(record, reasonNoEventType, errors.New("the message has no "+kafkax.HeaderEventType+" header"))
		return
	default:
		// A new event of the topic is nothing to a reader that does not
		// know it.
		r.line.Skip(at)
		return
	}

	if record.Value == nil {
		if err := r.hub.ApplyTombstone(string(record.Key), at); err != nil {
			r.skip(record, reasonInvalid, err)
		}
		return
	}
	update := &linev1.LineUpdated{}
	if err := proto.Unmarshal(record.Value, update); err != nil {
		r.line.Skip(at)
		r.skip(record, reasonUndecodable, err)
		return
	}
	if err := r.hub.ApplyState(update, at); err != nil {
		r.skip(record, reasonInvalid, err)
	}
}

func (r *LineReader) skip(record *kgo.Record, reason string, err error) {
	skipMessage(r.skipped, r.logger, record, reason, err)
}
