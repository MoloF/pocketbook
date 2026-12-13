package line

import (
	"context"
	"errors"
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
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// watchdogPass is the name the passes over the line are watched under.
	watchdogPass = "line-pass"
	// passInterval is how often the line is looked over for matches the feed
	// is silent about and markets to forget.
	passInterval = time.Second
	// passTimeout is the time one pass has: to wait for its turn behind a
	// write of a handler, which has the time of a handler, and to write.
	passTimeout = 10 * time.Second
)

// lineUpdatedType is the event-type of every message of line.odds, the
// tombstones included; eventDescribedType that of every message of
// feed.events.
var (
	lineUpdatedType    = string((&linev1.LineUpdated{}).ProtoReflect().Descriptor().FullName())
	eventDescribedType = string((&feedv1.EventDescribed{}).ProtoReflect().Descriptor().FullName())
)

// sender is what the writer needs of Kafka; *kafkax.Producer is one. Send
// writes the messages in the order given and returns how many of the first
// ones the brokers have confirmed.
type sender interface {
	Send(ctx context.Context, messages []kafkax.Message) (int, error)
}

// writer writes the changes of the line to line.odds and keeps them in the
// line once Kafka has them.
type writer struct {
	line     *Line
	producer sender
	topic    string
	now      func() time.Time
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// turn lets one change at a time be decided, written and kept. Two
	// changes decided from one state of a selection would both take its
	// next version; and a state written between the decision of another
	// change and its keeping would be lost from the line. The producer
	// writes one batch at a time anyway, so the turn costs no throughput.
	turn chan struct{}

	staleUpdates, lateUpdates prometheus.Counter
	staleDescriptions         prometheus.Counter
}

func newWriter(line *Line, producer sender, topic string, logger *slog.Logger, watchdog *obs.Watchdog) *writer {
	return &writer{
		line:     line,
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

func (w *writer) collectors() []prometheus.Collector {
	return []prometheus.Collector{w.staleUpdates, w.lateUpdates, w.staleDescriptions}
}

// change decides a change of the line, writes it to line.odds and keeps
// what Kafka confirmed. It returns the error of the decision, or of the
// write when Kafka did not confirm all of it; ctx is the deadline of both,
// and of the wait for the turn.
func (w *writer) change(ctx context.Context, decide func(now time.Time) (change, error)) error {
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
	messages, err := w.messages(c.writes, now)
	if err != nil {
		return err
	}
	confirmed := 0
	if len(messages) > 0 {
		confirmed, err = w.producer.Send(ctx, messages)
	}
	w.line.commit(c, confirmed, now)
	if err != nil {
		return err
	}
	switch {
	case c.late:
		w.lateUpdates.Inc()
	case c.stale:
		w.staleUpdates.Inc()
	}
	return nil
}

// messages are the writes as messages of line.odds. The key of each is the
// selection; a tombstone has no payload.
func (w *writer) messages(writes []write, now time.Time) ([]kafkax.Message, error) {
	messages := make([]kafkax.Message, 0, len(writes))
	for _, write := range writes {
		message := kafkax.Message{Topic: w.topic, Key: write.selection.String(), EventType: lineUpdatedType}
		if s := write.state; s != nil {
			id, err := uuid.NewV7()
			if err != nil {
				return nil, err
			}
			payload, err := proto.Marshal(&linev1.LineUpdated{
				Envelope:     &commonv1.Envelope{EventId: id.String(), EntityVersion: s.version, OccurredAt: timestamppb.New(now)},
				SelectionId:  s.selection.String(),
				EventId:      s.event.String(),
				MarketId:     s.market.String(),
				Odds:         s.odds,
				MarketStatus: s.status,
				FeedVersion:  s.feedVersion,
			})
			if err != nil {
				return nil, err
			}
			message.Payload = payload
		}
		messages = append(messages, message)
	}
	return messages, nil
}

// handlers registers the handlers of the feed with the consumer of line-service.
// A handler returns once Kafka has confirmed what it wrote, and the consumer
// commits the offset of the message after that: a failure between the two
// brings the message again, and the line finds it not newer than what it
// has (MEC-KAFKA).
func (w *writer) handlers(consumer *kafkax.Consumer) error {
	err := kafkax.Handle(consumer, func(ctx context.Context, update *feedv1.OddsReceived) error {
		return permanentIfInvalid(w.change(ctx, func(now time.Time) (change, error) { return w.line.onOdds(update, now) }))
	})
	if err != nil {
		return err
	}
	err = kafkax.Handle(consumer, func(ctx context.Context, result *feedv1.ResultReported) error {
		return permanentIfInvalid(w.change(ctx, func(time.Time) (change, error) { return w.line.onResult(result) }))
	})
	if err != nil {
		return err
	}
	// A description writes nothing to line.odds, so it takes no turn. A
	// tombstone of feed.events says the feed is done with the match: the
	// line forgets its description with the match, so the tombstone changes
	// nothing. A value of no bytes is no tombstone, and no description
	// either: it goes to the dead-letter topic.
	return kafkax.HandleWithTombstones(consumer, func(_ context.Context, described *feedv1.EventDescribed) error {
		stale, err := w.line.onDescription(described, w.now())
		if err != nil {
			return permanentIfInvalid(err)
		}
		if stale {
			w.staleDescriptions.Inc()
		}
		return nil
	}, func(context.Context) error { return nil })
}

func permanentIfInvalid(err error) error {
	if errors.Is(err, ErrInvalid) {
		return kafkax.Permanent(err)
	}
	return err
}

// passEvery looks the line over every passInterval until ctx is cancelled:
// it suspends the matches the feed is silent about and forgets the markets
// closed long enough. A pass that could not write is done again by the next.
func (w *writer) passEvery(ctx context.Context) {
	ticker := time.NewTicker(passInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		end := w.watchdog.Begin(watchdogPass, passTimeout)
		passCtx, cancel := context.WithTimeout(ctx, passTimeout)
		err := w.change(passCtx, func(now time.Time) (change, error) { return w.line.due(now), nil })
		cancel()
		end()
		if err != nil && ctx.Err() == nil {
			w.logger.Warn("a pass over the line could not write, the next one tries again", "error", fmt.Sprint(err))
		}
	}
}
