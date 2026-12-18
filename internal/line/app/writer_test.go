package app

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/line"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// A write reaches line.odds under its selection's key, with the ids as the
// contracts write them: the topic is compacted by that key, and the copies
// of the line find a selection, its market and its match by those ids.
func TestMessages(t *testing.T) {
	state := line.State{
		Selection:   ids.SelectionID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c01")},
		Event:       ids.MatchID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c02")},
		Market:      ids.MarketID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03")},
		Odds:        "1.90",
		Status:      line.Open,
		Version:     4,
		FeedVersion: 7,
	}
	tombstone := line.Write{Selection: ids.SelectionID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c04")}}
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	w := &Writer{topic: "line.odds"}
	messages, err := w.messages([]line.Write{{Selection: state.Selection, State: &state}, tombstone}, now)
	if err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c01", "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c04"}
	if len(messages) != len(wantKeys) {
		t.Fatalf("%d messages, want %d", len(messages), len(wantKeys))
	}
	for i, m := range messages {
		if m.Topic != "line.odds" || m.Key != wantKeys[i] || m.EventType != "pocketbook.line.v1.LineUpdated" {
			t.Errorf("message %d goes to %s under the key %q as %s, want line.odds under %q as LineUpdated", i, m.Topic, m.Key, m.EventType, wantKeys[i])
		}
	}
	if messages[1].Payload != nil {
		t.Errorf("the tombstone carries %d bytes, want none", len(messages[1].Payload))
	}

	var got linev1.LineUpdated
	if err := proto.Unmarshal(messages[0].Payload, &got); err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(got.GetEnvelope().GetEventId()); err != nil {
		t.Errorf("event_id %q of the envelope is not a UUID", got.GetEnvelope().GetEventId())
	}
	// The envelope's id is new with every message.
	got.Envelope.EventId = ""
	want := &linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EntityVersion: 4, OccurredAt: timestamppb.New(now)},
		SelectionId:  "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c01",
		EventId:      "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c02",
		MarketId:     "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03",
		Odds:         "1.90",
		MarketStatus: linev1.MarketStatus_MARKET_STATUS_OPEN,
		FeedVersion:  7,
	}
	if !proto.Equal(&got, want) {
		t.Errorf("LineUpdated = %v, want %v", &got, want)
	}
}
