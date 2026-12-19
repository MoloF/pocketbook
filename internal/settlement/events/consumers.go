// Package events reads the Kafka topics settlement-service follows:
// feed.results into the results' jobs and bet.events into the bets'
// projection. It is the transport layer for events: a record becomes a
// scenario's call, and a record that can never be processed goes to its
// dead-letter topic. It never reaches the database itself.
package events

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/internal/settlement/app"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// Topic names a topic and the consumer group the service reads it in.
type Topic struct {
	Name  string
	Group string
}

// NewResultConsumer returns the consumer of feed.results, which runs the
// job of every result; no more than handlers of them work on the database
// at once.
func NewResultConsumer(
	brokers []string, sasl kafkax.SASL, topic Topic, results *app.Results, handlers int, logger *slog.Logger, watchdog *obs.Watchdog,
) (*kafkax.Consumer, error) {
	consumer, err := newConsumer(brokers, sasl, topic, logger, watchdog)
	if err != nil {
		return nil, err
	}
	if err := handle(consumer, kafkax.NewTurns(handlers), results.Apply); err != nil {
		return nil, err
	}
	return consumer, nil
}

// NewBetConsumer returns the consumer of bet.events, which keeps the
// projection of the bets. The two events of a bet share the turns: no more
// than handlers connections go to bet.events.
func NewBetConsumer(
	brokers []string, sasl kafkax.SASL, topic Topic, bets *app.Bets, handlers int, logger *slog.Logger, watchdog *obs.Watchdog,
) (*kafkax.Consumer, error) {
	consumer, err := newConsumer(brokers, sasl, topic, logger, watchdog)
	if err != nil {
		return nil, err
	}
	turns := kafkax.NewTurns(handlers)
	if err := errors.Join(handle(consumer, turns, bets.Accepted), handle(consumer, turns, bets.Voided)); err != nil {
		return nil, err
	}
	return consumer, nil
}

func newConsumer(brokers []string, sasl kafkax.SASL, topic Topic, logger *slog.Logger, watchdog *obs.Watchdog) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.SASL, cfg.Group, cfg.Topics = brokers, sasl, topic.Group, []string{topic.Name}
	return kafkax.NewConsumer(cfg, logger, watchdog)
}

// handle registers the handler of the events of type E. A handler works on
// the database only in its turn, one turn for each connection of the pool
// its consumer may take, and a message that can never be processed goes to
// the dead-letter topic.
func handle[E proto.Message](consumer *kafkax.Consumer, turns kafkax.Turns, apply func(ctx context.Context, event E) error) error {
	return kafkax.Handle(consumer, func(ctx context.Context, event E) error {
		err := turns.Run(ctx, func() error { return apply(ctx, event) })
		if errors.Is(err, settle.ErrInvalid) {
			return kafkax.Permanent(err)
		}
		return err
	})
}
