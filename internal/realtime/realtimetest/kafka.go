package realtimetest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// Producer writes a test's messages.
type Producer struct {
	t      *testing.T
	client *kgo.Client
}

// NewProducer returns a producer to the brokers, closed when the test ends.
func NewProducer(t *testing.T, brokers []string) *Producer {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return &Producer{t: t, client: client}
}

// EventType is the event-type header of m's messages.
func EventType(m proto.Message) string {
	return string(m.ProtoReflect().Descriptor().FullName())
}

// Publish writes the event with its type in the header; a nil event writes a
// message of the type with no value, a tombstone.
func (p *Producer) Publish(topic, key, eventType string, event proto.Message) {
	p.t.Helper()
	var value []byte
	if event != nil {
		var err error
		if value, err = proto.Marshal(event); err != nil {
			p.t.Fatal(err)
		}
	}
	p.Raw(&kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(eventType)}}})
}

// Raw writes the record, or fails the test.
func (p *Producer) Raw(record *kgo.Record) {
	p.t.Helper()
	if err := p.Send(record); err != nil {
		p.t.Fatal(err)
	}
}

// Send writes a record and returns its error: it may be called from any
// goroutine, where the test may not stop.
func (p *Producer) Send(record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return p.client.ProduceSync(ctx, record).FirstErr()
}

// LineState writes an open selection's state as line-service does.
func (p *Producer) LineState(topic, selection, event, market, odds string, version int64) {
	p.t.Helper()
	p.Publish(topic, selection, EventType(&linev1.LineUpdated{}), State(selection, event, market, odds, linev1.MarketStatus_MARKET_STATUS_OPEN, version))
}

// State is a selection's state at the version.
func State(selection, event, market, odds string, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
		SelectionId: selection, EventId: event, MarketId: market, Odds: odds, MarketStatus: status,
	}
}

// BetRecord is a BetAccepted of p's bet as wallet-service writes it to the
// topic.
func BetRecord(t *testing.T, topic string, p personal.Player, betID string) *kgo.Record {
	t.Helper()
	event := &betv1.BetAccepted{Envelope: Envelope(p.Brand), BetId: betID, PlayerId: p.ID}
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Key: []byte(p.ID), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(EventType(event))}}}
}

// Envelope is the envelope of a brand's event at version 1.
func Envelope(brand string) *commonv1.Envelope {
	return &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, BrandId: brand}
}
