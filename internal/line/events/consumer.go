// Package events reads the Kafka topics line-service follows: the feed,
// feed.odds, feed.results and feed.events, into the writer's scenarios, and
// at the start line.odds and feed.events back into the line. It is the
// transport layer for events: a record becomes a scenario's call or is read
// back into the line, and a message of the feed that can never be applied
// goes to its dead-letter topic. It never decides a change itself.
package events

import (
	"context"
	"errors"
	"log/slog"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/line/app"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// NewFeedConsumer returns the consumer of the feed's topics in the group,
// each message handed to the writer.
//
// A handler returns once Kafka has confirmed what it wrote, and the
// consumer commits the message's offset after that: a failure between the
// two brings the message again, and the line finds it not newer than what
// it has.
func NewFeedConsumer(
	brokers []string, sasl kafkax.SASL, group string, topics []string, writer *app.Writer, logger *slog.Logger, watchdog *obs.Watchdog,
) (*kafkax.Consumer, error) {
	cfg := kafkax.DefaultConsumerConfig()
	cfg.Brokers, cfg.SASL, cfg.Group, cfg.Topics = brokers, sasl, group, topics
	consumer, err := kafkax.NewConsumer(cfg, logger, watchdog)
	if err != nil {
		return nil, err
	}
	err = errors.Join(
		kafkax.Handle(consumer, func(ctx context.Context, update *feedv1.OddsReceived) error {
			return permanentIfInvalid(writer.Odds(ctx, update))
		}),
		kafkax.Handle(consumer, func(ctx context.Context, result *feedv1.ResultReported) error {
			return permanentIfInvalid(writer.Result(ctx, result))
		}),
		// A tombstone of feed.events says the feed is done with the match:
		// the line forgets its description with the match, so the tombstone
		// changes nothing. A value of no bytes is no tombstone, and no
		// description either: it goes to the dead-letter topic.
		kafkax.HandleWithTombstones(consumer, func(_ context.Context, described *feedv1.EventDescribed) error {
			return permanentIfInvalid(writer.Describe(described))
		}, func(context.Context) error { return nil }),
	)
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

// permanentIfInvalid sends a message the line can never apply to the
// dead-letter topic; any other error is tried again.
func permanentIfInvalid(err error) error {
	if errors.Is(err, line.ErrInvalid) {
		return kafkax.Permanent(err)
	}
	return err
}
