// Package events reads the Kafka topics wallet-service follows: line.odds
// into the copy of the line, player.events into the players' copy and
// settlement.events into the bets. It is the transport layer for events: a
// record becomes a scenario's call, and a record that can never be applied
// goes to its dead-letter topic. It never reaches the database itself.
package events

import (
	"context"
	"errors"
	"log/slog"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// Topic names a topic and the consumer group the service reads it in.
type Topic struct {
	Name  string
	Group string
}

// NewPlayerConsumer returns the consumer of player.events, which applies
// every player's state to the players' copy. No more than handlers of them
// work on the database at once; the others wait here, not in the pool.
func NewPlayerConsumer(
	brokers []string, sasl kafkax.SASL, topic Topic, players *app.Players, handlers int, logger *slog.Logger, watchdog *obs.Watchdog,
) (*kafkax.Consumer, error) {
	consumer, err := newConsumer(brokers, sasl, topic, logger, watchdog)
	if err != nil {
		return nil, err
	}
	turns := kafkax.NewTurns(handlers)
	err = kafkax.Handle(consumer, func(ctx context.Context, event *playerv1.PlayerUpdated) error {
		return turns.Run(ctx, func() error {
			_, err := players.Apply(ctx, event)
			if errors.Is(err, betting.ErrInvalidPlayer) {
				return kafkax.Permanent(err)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

// NewSettlementConsumer returns the consumer of settlement.events, which
// applies the settlements to the bets, handlers of them at once at most.
func NewSettlementConsumer(
	brokers []string, sasl kafkax.SASL, topic Topic, settler *app.Settler, handlers int, logger *slog.Logger, watchdog *obs.Watchdog,
) (*kafkax.Consumer, error) {
	consumer, err := newConsumer(brokers, sasl, topic, logger, watchdog)
	if err != nil {
		return nil, err
	}
	turns := kafkax.NewTurns(handlers)
	err = kafkax.Handle(consumer, func(ctx context.Context, event *settlementv1.BetSettled) error {
		return turns.Run(ctx, func() error {
			err := settler.Apply(ctx, event)
			if errors.Is(err, app.ErrInvalidSettlement) {
				return kafkax.Permanent(err)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

func newConsumer(brokers []string, sasl kafkax.SASL, topic Topic, logger *slog.Logger, watchdog *obs.Watchdog) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.SASL, cfg.Group, cfg.Topics = brokers, sasl, topic.Group, []string{topic.Name}
	return kafkax.NewConsumer(cfg, logger, watchdog)
}
