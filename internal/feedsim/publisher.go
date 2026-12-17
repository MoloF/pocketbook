package feedsim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/feedsim/scenario"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

const (
	// slotInterval is the slot the publisher sends in: it wakes up this
	// often and sends what the rate owes it by then. Short enough to spread
	// the highest rate evenly, long enough for one send to fit in.
	slotInterval = 10 * time.Millisecond
	// slotsPerSecond is how many slots a second holds: the denominator of
	// the quota of a slot.
	slotsPerSecond = int(time.Second / slotInterval)
	// sendTimeout is the time one send has, far longer than a slot: a
	// broker that answers slowly is no reason to drop messages, and what a
	// send did not get confirmed goes first in the next slot.
	sendTimeout = 5 * time.Second
	// watchdogPublisher is the name the sends are watched under.
	watchdogPublisher = "feed-publisher"
)

// producer is all the publisher needs of Kafka; *kafkax.Producer is one.
//
// Send writes the messages in the order given and returns how many of the
// first ones the brokers have confirmed; when that is fewer than all, err
// says what stopped the first one that is not. Send is back by the deadline
// of ctx.
type producer interface {
	Send(ctx context.Context, messages []kafkax.Message) (int, error)
}

// publisher sends the steps of a scenario to Kafka at the rate of the
// configuration.
//
// It wakes up every slot and sends what the rate owes it: acc += rate, due
// = acc / slotsPerSecond, acc %= slotsPerSecond, so a rate that is not a
// multiple of the slots of a second still comes out right over a second.
//
// A tick its receiver was too late for is dropped by the ticker, and
// nothing is caught up afterwards: a slot that was missed is a shortfall of
// the run and never a burst, which would hide the pacing instead of showing
// it.
type publisher struct {
	scenario *scenario.Scenario
	producer producer
	// rate is how many steps a second the publisher sends.
	rate     int
	logger   *slog.Logger
	watchdog *obs.Watchdog
	// origin is when the publisher was made: step n goes out about n / rate
	// after it, and a match kicks off at the time of its step.
	origin time.Time

	// acc is the quota of the slots so far that no whole step was due for
	// yet.
	acc int
	// tail are the messages of the last send that the brokers did not
	// confirm. They go first in the next slot, which takes that many fewer
	// new steps, so nothing is lost, nothing is sent out of order and the
	// tail does not grow past the messages of one slot.
	tail []kafkax.Message

	published *prometheus.CounterVec
}

// newPublisher returns the publisher of a scenario. Nothing runs yet, and
// no connection is open: a broker that is down shows in the first send.
func newPublisher(s *scenario.Scenario, p producer, t scenario.Topics, rate int, logger *slog.Logger, watchdog *obs.Watchdog) *publisher {
	published := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "feed_published_total",
		Help: "Messages of the feed the brokers have confirmed, by topic.",
	}, []string{"topic"})
	// Every series exists from the start: a topic nothing was written to
	// yet then reads zero on /metrics instead of being absent.
	for _, topic := range []string{t.Odds, t.Results, t.Events} {
		published.WithLabelValues(topic)
	}
	return &publisher{
		scenario:  s,
		producer:  p,
		rate:      rate,
		logger:    logger,
		watchdog:  watchdog,
		origin:    time.Now(),
		published: published,
	}
}

// collectors returns the metrics of the publisher, for Telemetry.Register.
func (p *publisher) collectors() []prometheus.Collector {
	return []prometheus.Collector{p.published}
}

// run sends a slot at a time until ctx is cancelled. A tick is a slot,
// whatever time it says: the slots the ticker dropped while a send ran late
// are not counted, and nothing is caught up. Nothing of it is left running
// when it returns.
func (p *publisher) run(ctx context.Context) {
	p.watchdog.Every(ctx, obs.Loop{Name: watchdogPublisher, Interval: slotInterval, Timeout: sendTimeout}, p.slot, p.sendFailed)
}

// slot sends the messages of one slot: what the last send left unconfirmed
// first, then the steps the rate owes.
func (p *publisher) slot(ctx context.Context) error {
	p.acc += p.rate
	due := p.acc / slotsPerSecond
	p.acc %= slotsPerSecond

	messages := p.tail
	for range max(0, due-len(p.tail)) {
		messages = append(messages, p.messages(p.scenario.Next())...)
	}
	if len(messages) == 0 {
		return nil
	}

	sent, err := p.producer.Send(ctx, messages)
	for _, message := range messages[:sent] {
		p.published.WithLabelValues(message.Topic).Inc()
	}
	// Cloned, so that the batch that was sent is not held by the few
	// messages that were left of it.
	p.tail = slices.Clone(messages[sent:])
	if err != nil {
		return &sendError{sent: sent, of: len(messages), err: err}
	}
	return nil
}

// sendError is a send that the brokers confirmed only the first sent of its
// messages of; the others go again in the next slot.
type sendError struct {
	sent, of int
	err      error
}

func (e *sendError) Error() string { return e.err.Error() }
func (e *sendError) Unwrap() error { return e.err }

// sendFailed writes one line per failed send. A send that the stop of the
// service cut off is not reported: nothing is wrong then.
func (p *publisher) sendFailed(err error) {
	attrs := []any{"error", err.Error()}
	var send *sendError
	if errors.As(err, &send) {
		attrs = append([]any{"sent", send.sent, "of", send.of}, attrs...)
	}
	p.logger.Error("feed messages not sent to Kafka", attrs...)
}

// finish publishes the result of every market still live when the slots
// stopped, in one send under ctx's deadline: what is left of
// FEED_SHUTDOWN_TIMEOUT. A match the feed never reported a result for would
// stay in line-service's line for ever: see scenario.Scenario.EndAll.
//
// It is called once, after run has returned, and before the producer is
// closed. The messages the last slot did not get confirmed are not sent
// again: that slot ended with the run, and the next run is a scenario of
// its own.
func (p *publisher) finish(ctx context.Context) {
	messages := p.messages(p.scenario.EndAll())
	if len(messages) == 0 {
		return
	}

	timeout := sendTimeout
	if deadline, has := ctx.Deadline(); has {
		timeout = time.Until(deadline)
	}
	end := p.watchdog.Begin(watchdogPublisher, timeout)
	defer end()

	sent, err := p.producer.Send(ctx, messages)
	for _, message := range messages[:sent] {
		p.published.WithLabelValues(message.Topic).Inc()
	}
	if err != nil {
		p.logger.Error("the results of the live events were not all published: their matches stay in the line",
			"sent", sent, "of", len(messages), "error", err.Error())
		return
	}
	p.logger.Info("the results of the live events are published", "results", sent)
}

// messages turns the records of a step into Kafka messages.
func (p *publisher) messages(records []scenario.Record) []kafkax.Message {
	messages := make([]kafkax.Message, 0, len(records))
	for _, r := range records {
		message, err := p.messageOf(r)
		if err != nil {
			// The step is lost: the generator has already moved past it.
			// Nothing else is, because a message that cannot be built is
			// no reason to stop the feed.
			p.logger.Error("feed message not built", "topic", r.Topic, "event_type", r.EventType, "error", err.Error())
			continue
		}
		messages = append(messages, message)
	}
	return messages
}

// messageOf is the Kafka message of a record. The two fields of the
// envelope that name the delivery come from the clock here: a
// deterministic event_id would make a consumer's inbox take a scenario's
// second run on the same stand for a repeat of the first and drop it. So
// does the start of a match in its description: the time of its kick-off
// step in this run. A record without an event is a tombstone, a message
// without a value.
func (p *publisher) messageOf(r scenario.Record) (kafkax.Message, error) {
	if r.Event == nil {
		return kafkax.Message{Topic: r.Topic, Key: r.Key, EventType: r.EventType}, nil
	}
	if described, is := r.Event.(*feedv1.EventDescribed); is {
		described.StartsAt = timestamppb.New(p.timeOfStep(r.Kickoff))
	}
	id, err := uuid.NewV7()
	if err != nil {
		return kafkax.Message{}, fmt.Errorf("make the id of the event: %w", err)
	}
	envelope := r.Event.GetEnvelope()
	envelope.EventId = id.String()
	envelope.OccurredAt = timestamppb.Now()

	payload, err := proto.Marshal(r.Event)
	if err != nil {
		return kafkax.Message{}, fmt.Errorf("marshal the event: %w", err)
	}
	return kafkax.Message{Topic: r.Topic, Key: r.Key, EventType: r.EventType, Payload: payload}, nil
}

// timeOfStep is when the step goes out at the rate: origin + step / rate,
// the seconds and the rest apart, so that a long run at a high rate does
// not overflow.
func (p *publisher) timeOfStep(step int) time.Time {
	rate := int64(p.rate)
	return p.origin.Add(time.Duration(int64(step)/rate)*time.Second + time.Duration(int64(step)%rate)*time.Second/time.Duration(rate))
}
