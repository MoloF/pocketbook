// Package app runs line-service's scenarios: an update of the feed, a
// result and a pass over the line, each decided by the line, written to
// line.odds and kept once Kafka confirms; and a description kept beside the
// line. It is the scenario layer: the transport hands it the feed, the rules
// come from the line, and it builds the LineUpdated events it writes.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogPass is the name the passes over the line are watched under.
	watchdogPass = "line-pass"
	// passTimeout is the time one pass has: to wait for its turn behind a
	// handler's write, which has a handler's time, and to write.
	passTimeout = 10 * time.Second
)

// lineUpdatedType is the event-type of every message of line.odds, the
// tombstones included.
var lineUpdatedType = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())

// Sender writes messages to Kafka in the order given and returns how many
// of the first ones the brokers have confirmed; *kafkax.Producer is one.
type Sender interface {
	Send(ctx context.Context, messages []kafkax.Message) (int, error)
}

// Writer writes the line's changes to line.odds and keeps them in the line
// once Kafka has them.
type Writer struct {
	line     *line.Line
	producer Sender
	topic    string
	now      func() time.Time
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// turn lets one change at a time be decided, written and kept. Two
	// changes decided from one state of a selection would both take its
	// next version, and a state written between another change's decision
	// and its keeping would be lost from the line. The producer writes one
	// batch at a time anyway, so the turn costs no throughput.
	turn chan struct{}

	staleUpdates, lateUpdates prometheus.Counter
	staleDescriptions         prometheus.Counter
}

// NewWriter returns the writer of the line to the topic.
func NewWriter(l *line.Line, producer Sender, topic string, logger *slog.Logger, watchdog *obs.Watchdog) *Writer {
	return &Writer{
		line:     l,
		producer: producer,
		topic:    topic,
		now:      time.Now,
		logger:   logger,
		watchdog: watchdog,
		turn:     make(chan struct{}, 1),
		staleUpdates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "line_stale_updates_total",
			Help: "Updates of the feed that changed nothing: not newer than the line, or of a closed market.",
		}),
		// Apart from the stale ones: a run of these shows that the service
		// was away, or behind the feed, for longer than LINE_REMOVE_AFTER.
		lateUpdates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "line_late_updates_total",
			Help: "Updates of the feed refused by their age: for a selection the line does not know, sent more than LINE_REMOVE_AFTER ago.",
		}),
		staleDescriptions: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "line_stale_descriptions_total",
			Help: "Descriptions of matches from the feed that changed nothing: not newer than the one the line has.",
		}),
	}
}

// Collectors returns the writer's metrics.
func (w *Writer) Collectors() []prometheus.Collector {
	return []prometheus.Collector{w.staleUpdates, w.lateUpdates, w.staleDescriptions}
}

// Odds applies an update of the feed. It returns once Kafka has confirmed
// what the update wrote.
func (w *Writer) Odds(ctx context.Context, update *feedv1.OddsReceived) error {
	return w.change(ctx, func(now time.Time) (line.Change, error) { return w.line.OnOdds(update, now) })
}

// Result applies a result of the feed. It returns once Kafka has confirmed
// what the result wrote.
func (w *Writer) Result(ctx context.Context, result *feedv1.ResultReported) error {
	return w.change(ctx, func(time.Time) (line.Change, error) { return w.line.OnResult(result) })
}

// Describe keeps a description of the feed beside the line. It writes
// nothing to line.odds, so it takes no turn.
func (w *Writer) Describe(described *feedv1.EventDescribed) error {
	stale, err := w.line.OnDescription(described, w.now())
	if err != nil {
		return err
	}
	if stale {
		w.staleDescriptions.Inc()
	}
	return nil
}

// PassEvery looks the line over every line.PassInterval until ctx is
// cancelled: it suspends the matches the feed is silent about and forgets
// the markets closed long enough. A pass that could not write is done again
// by the next.
func (w *Writer) PassEvery(ctx context.Context) {
	w.watchdog.Every(ctx, obs.Loop{Name: watchdogPass, Interval: line.PassInterval, Timeout: passTimeout},
		func(ctx context.Context) error {
			return w.change(ctx, func(now time.Time) (line.Change, error) { return w.line.Due(now), nil })
		},
		func(err error) {
			w.logger.Warn("a pass over the line could not write, the next one tries again", "error", fmt.Sprint(err))
		})
}

// change decides a change of the line, writes it to line.odds and keeps
// what Kafka confirmed. It returns the decision's error, or the write's when
// Kafka did not confirm all of it; ctx bounds both, and the wait for the
// turn.
func (w *Writer) change(ctx context.Context, decide func(now time.Time) (line.Change, error)) error {
	select {
	case w.turn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-w.turn }()

	now := w.now()
	c, err := decide(now)
	if err != nil {
		return err
	}
	messages, err := w.messages(c.Writes, now)
	if err != nil {
		return err
	}
	confirmed := 0
	if len(messages) > 0 {
		confirmed, err = w.producer.Send(ctx, messages)
	}
	w.line.Commit(c, confirmed, now)
	if err != nil {
		return err
	}
	switch {
	case c.Late:
		w.lateUpdates.Inc()
	case c.Stale:
		w.staleUpdates.Inc()
	}
	return nil
}

// messages are the writes as messages of line.odds. The key of each is the
// selection; a tombstone has no payload.
func (w *Writer) messages(writes []line.Write, now time.Time) ([]kafkax.Message, error) {
	messages := make([]kafkax.Message, 0, len(writes))
	for _, write := range writes {
		message := kafkax.Message{Topic: w.topic, Key: write.Selection.String(), EventType: lineUpdatedType}
		if write.State != nil {
			payload, err := lineUpdated(write.State, now)
			if err != nil {
				return nil, err
			}
			message.Payload = payload
		}
		messages = append(messages, message)
	}
	return messages, nil
}

// lineUpdated is the LineUpdated event of a state, written at the time now.
func lineUpdated(s *line.State, now time.Time) ([]byte, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	return proto.Marshal(&linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EventId: id.String(), EntityVersion: s.Version, OccurredAt: timestamppb.New(now)},
		SelectionId:  s.Selection.String(),
		EventId:      s.Event.String(),
		MarketId:     s.Market.String(),
		Odds:         s.Odds,
		MarketStatus: s.Status.MarketStatus(),
		FeedVersion:  s.FeedVersion,
	})
}
