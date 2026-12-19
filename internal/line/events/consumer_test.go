package events

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"google.golang.org/protobuf/proto"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/line/app"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// failingSender stands for a broker that does not answer while failing is
// set, and is the real producer once it is not.
type failingSender struct {
	real     app.Sender
	failing  atomic.Bool
	attempts atomic.Int64
}

func (f *failingSender) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	f.attempts.Add(1)
	if f.failing.Load() {
		return 0, errors.New("kafka: the broker does not answer")
	}
	return f.real.Send(ctx, messages)
}

// The feed's offset is committed only once the broker has the state the
// update made: while line.odds cannot be written the update is tried again
// and its offset stays where it was; once the broker answers, the state is
// written and the offset moves past the update. A handler that let the
// failure go would commit the offset of an update line.odds never got.
func TestNewFeedConsumer_offsetAfterBroker(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	const partitions = 3
	odds, lineTopic := theStand.NewTopic(ctx, t, partitions), theStand.NewTopicWith(ctx, t, partitions, map[string]string{"cleanup.policy": "compact"})
	feed := []string{odds, theStand.NewTopic(ctx, t, partitions), theStand.NewTopicWith(ctx, t, partitions, map[string]string{"cleanup.policy": "compact"})}
	for _, topic := range feed {
		theStand.CreateTopic(ctx, t, topic+kafkax.DLQSuffix, partitions)
	}
	group := "line-" + odds

	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	away := &failingSender{real: producer}
	away.failing.Store(true)
	logger, watchdog := discard(t)
	l := line.New(decimal.RequireFromString("0.05"), time.Hour, 7*time.Second, 2*time.Hour)
	consumer, err := NewFeedConsumer(theStand.KafkaBrokers(t), kafkax.SASL{}, group, feed, app.NewWriter(l, away, lineTopic, logger, watchdog), logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	consumed := make(chan error, 1)
	go func() { consumed <- consumer.Run(ctx) }()

	m := linetest.NewMatch()
	publishOdds(ctx, t, producer, odds, m.Odds(0, 0, "2.00", 1, time.Now()))
	standtest.Eventually(t, waitTimeout, "the update tried again", func() bool { return away.attempts.Load() >= 3 })
	// Commits come once a second: two of them have had their chance.
	time.Sleep(2 * time.Second)
	if got := committedOf(ctx, t, group, odds); got != 0 {
		t.Fatalf("the offsets committed of the feed add up to %d while line.odds cannot be written, want 0", got)
	}
	if got := recordsOf(ctx, t, lineTopic); got != 0 {
		t.Fatalf("line.odds holds %d records, want none", got)
	}

	away.failing.Store(false)
	standtest.Eventually(t, waitTimeout, "the state in line.odds once the broker answers", func() bool { return recordsOf(ctx, t, lineTopic) == 1 })
	standtest.Eventually(t, waitTimeout, "the offset past the update", func() bool { return committedOf(ctx, t, group, odds) == 1 })
	cancel()
	if err := <-consumed; err != nil {
		t.Errorf("Run = %v after a stop, want nil", err)
	}
}

// publishOdds writes an update of the feed as feed-simulator does: the key
// is the match.
func publishOdds(ctx context.Context, t *testing.T, producer *kafkax.Producer, topic string, update *feedv1.OddsReceived) {
	t.Helper()
	payload, err := proto.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	message := kafkax.Message{Topic: topic, Key: update.GetEventId(), EventType: string(update.ProtoReflect().Descriptor().FullName()), Payload: payload}
	if _, err := producer.Send(ctx, []kafkax.Message{message}); err != nil {
		t.Fatalf("publish to %s: %v", topic, err)
	}
}
