package load

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// eventRecord is an event of the topics as the service writes it.
func eventRecord(t *testing.T, event proto.Message) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())}}}
}

func betAccepted(eventID, brand, betID string) *betv1.BetAccepted {
	return &betv1.BetAccepted{Envelope: &commonv1.Envelope{EventId: eventID, BrandId: brand}, BetId: betID}
}

func balanceChanged(eventID, brand, txID string, reason walletv1.BalanceChangeReason) *walletv1.BalanceChanged {
	return &walletv1.BalanceChanged{Envelope: &commonv1.Envelope{EventId: eventID, BrandId: brand}, LedgerTxId: txID, Reason: reason}
}

// The events of the run against the bets and the deposits it made: a
// delivery twice is one effect, two event_ids for one bet or one operation
// are two, and an effect that never came is lost.
func TestEventWatch_judge(t *testing.T) {
	const (
		brand   = "brand-of-the-run"
		hold    = walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_ACCEPTED
		deposit = walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_DEPOSIT
	)
	answered := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	accepted := map[string]time.Time{"b1": answered, "b2": answered}
	healthy := []proto.Message{
		betAccepted("e1", brand, "b1"), betAccepted("e2", brand, "b2"),
		balanceChanged("e3", brand, "t1", hold), balanceChanged("e4", brand, "t2", hold),
		balanceChanged("e5", brand, "t3", deposit),
	}
	tests := []struct {
		name           string
		more           []proto.Message
		drop           int // how many of healthy to leave out, from the first
		wantLost       int
		wantDuplicates int
	}{
		{name: "every effect once"},
		{name: "a delivery twice", more: []proto.Message{betAccepted("e1", brand, "b1"), balanceChanged("e5", brand, "t3", deposit)}},
		{name: "the events of another run", more: []proto.Message{betAccepted("x", "another brand", "b9")}},
		{name: "a bet accepted twice", more: []proto.Message{betAccepted("e9", brand, "b1")}, wantDuplicates: 1},
		{name: "an operation with two events", more: []proto.Message{balanceChanged("e9", brand, "t1", hold)}, wantDuplicates: 1},
		{name: "a bet the run never got", more: []proto.Message{betAccepted("e9", brand, "b9")}, wantDuplicates: 1},
		{name: "a BetAccepted that never came", drop: 1, wantLost: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newTestEventWatch(brand)
			for _, event := range append(healthy[tt.drop:], tt.more...) {
				w.note(eventRecord(t, event), answered.Add(40*time.Millisecond))
			}
			verdict := w.judge(accepted, 1)
			if verdict.lost != tt.wantLost || verdict.duplicates != tt.wantDuplicates {
				t.Errorf("lost %d, duplicates %d; want %d and %d (%s)", verdict.lost, verdict.duplicates, tt.wantLost, tt.wantDuplicates, verdict.firstProblem)
			}
			if want := 2 - tt.wantLost; len(verdict.latencies) != want || verdict.latencies[0] != 40*time.Millisecond {
				t.Errorf("latencies %v, want %d of 40ms", verdict.latencies, want)
			}
		})
	}

	t.Run("a deposit without its event", func(t *testing.T) {
		w := newTestEventWatch(brand)
		for _, event := range healthy {
			w.note(eventRecord(t, event), answered)
		}
		if verdict := w.judge(accepted, 2); verdict.lost != 1 {
			t.Errorf("lost %d, want the one deposit of two without its BalanceChanged (%s)", verdict.lost, verdict.firstProblem)
		}
	})
}

// newTestEventWatch reads the events of a brand without a Kafka client: the
// tests hand it the records themselves.
func newTestEventWatch(brand string) *eventWatch {
	return &eventWatch{
		brand:       brand,
		betAccepted: map[string]arrived{},
		balances:    map[string]arrived{},
		reasons:     map[string]walletv1.BalanceChangeReason{},
	}
}
