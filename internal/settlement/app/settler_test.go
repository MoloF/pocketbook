package app

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// A reason's series is on /metrics before its first bet, at zero:
// increase() over a series that appears with its first value sees nothing.
func TestNewLeftOutCounter(t *testing.T) {
	if n := testutil.CollectAndCount(newLeftOutCounter(), "settlement_bets_left_out_total"); n != 1 {
		t.Errorf("a new settlement_bets_left_out_total has %d series, want the one of overflow", n)
	}
}

// A settlement's event carries the bet's ids as the contracts write them and
// goes under the player's key, the partition wallet-service reads the
// player's settlements from in order.
func TestBetSettled(t *testing.T) {
	bet := settle.Bet{
		ID:       ids.BetID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c01")},
		BrandID:  ids.BrandID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c02")},
		PlayerID: ids.PlayerID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03")},
	}
	payout, err := money.Parse("25")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	event, err := betSettled("settlement.events", bet, 3, settle.OutcomeWin, payout, at)
	if err != nil {
		t.Fatal(err)
	}
	if event.Topic != "settlement.events" || event.Key != "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03" {
		t.Errorf("the event goes to %s under the key %q, want settlement.events under the player", event.Topic, event.Key)
	}
	got, ok := event.Message.(*settlementv1.BetSettled)
	if !ok {
		t.Fatalf("the event is a %T, want a BetSettled", event.Message)
	}
	if _, err := uuid.Parse(got.GetEnvelope().GetEventId()); err != nil {
		t.Errorf("event_id %q of the envelope is not a UUID", got.GetEnvelope().GetEventId())
	}
	// The envelope's id is new with every event.
	got.Envelope.EventId = ""
	want := &settlementv1.BetSettled{
		Envelope: &commonv1.Envelope{
			EntityVersion: 3,
			BrandId:       "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c02",
			OccurredAt:    timestamppb.New(at),
		},
		BetId:         "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c01",
		PlayerId:      "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03",
		Outcome:       commonv1.Outcome_OUTCOME_WIN,
		TargetPayout:  "25",
		ResultVersion: 3,
	}
	if !proto.Equal(got, want) {
		t.Errorf("BetSettled = %v, want %v", got, want)
	}
}
