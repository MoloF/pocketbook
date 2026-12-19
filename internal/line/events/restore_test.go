package events

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The reading back goes to the ends Kafka names when it begins, however
// many fetches that takes. A record larger than a fetch comes alone, and
// the record after it, in the next fetch, is read too. The reading of
// line.odds and that of feed.events are this one.
func TestReadBack_severalFetches(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	// Random bytes, which the producer's compression cannot bring under one
	// fetch of the reader, a quarter of a MiB; each record in a send of its
	// own, a batch of its own.
	const fetchMaxBytes = 256 << 10
	big := make([]byte, fetchMaxBytes+fetchMaxBytes/2)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	for i, payload := range [][]byte{big, []byte("the last one")} {
		message := kafkax.Message{Topic: topic, Key: fmt.Sprint("record-", i), EventType: lineUpdatedType, Payload: payload}
		if _, err := producer.Send(ctx, []kafkax.Message{message}); err != nil {
			t.Fatal(err)
		}
	}
	logger, watchdog := discard(t)
	var offsets []int64
	if err := readBack(ctx, theStand.KafkaBrokers(t), kafkax.SASL{}, topic, time.Now, logger, watchdog, func(record *kgo.Record, _ time.Time) {
		offsets = append(offsets, record.Offset)
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(offsets, []int64{0, 1}) {
		t.Errorf("the reading back applied the records at the offsets %v, want both, 0 and 1", offsets)
	}
}

// The reading back goes by its reader's position: a transaction ends a
// partition with a control record, and the reading ends there too. Without
// the control records it would wait for a record that never comes, and the
// service would never read the feed.
func TestRestoreLine_controlRecord(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	m := linetest.NewMatch()
	value, err := proto.Marshal(&linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, OccurredAt: timestamppb.Now()},
		SelectionId: m.Selections[0][0].String(), EventId: m.Event.String(), MarketId: m.Markets[0].String(),
		Odds: "1.90", MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN, FeedVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.TransactionalID("line-test-"+uuid.Must(uuid.NewV7()).String()), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Key: []byte(m.Selections[0][0].String()), Value: value,
		Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}}}
	if err := writer.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := writer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	// The transaction's coordinator writes the commit's marker a moment
	// after the commit has returned.
	standtest.Eventually(t, waitTimeout, "the marker of the commit at the end of the partition", func() bool { return recordsOf(ctx, t, topic) == 2 })

	l := line.New(decimal.RequireFromString("0.05"), 10*time.Second, 30*time.Second, 10*time.Minute)
	logger, watchdog := discard(t)
	readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := restoreLine(readCtx, theStand.KafkaBrokers(t), kafkax.SASL{}, topic, l, time.Now, logger, watchdog); err != nil {
		t.Fatalf("restoreLine = %v, want the reading to end at the control record", err)
	}
	if got := l.Selections(); got != 1 {
		t.Errorf("the line read back holds %d selections, want 1", got)
	}
}
