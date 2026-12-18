package betting

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// staleAfter is how far behind the copy may be in these tests.
const staleAfter = 5 * time.Second

var open = linev1.MarketStatus_MARKET_STATUS_OPEN

func stateOf(selection uuid.UUID, odds string, status linev1.MarketStatus, version int64) *linev1.LineUpdated {
	return &linev1.LineUpdated{
		Envelope:     &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version},
		SelectionId:  selection.String(),
		Odds:         odds,
		MarketStatus: status,
	}
}

// A selection keeps its greatest version's state, whatever order its states
// come in and however often.
func TestLine_anyOrder(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	selection := ids.SelectionID{UUID: uuid.Must(uuid.NewV7())}
	states := []*linev1.LineUpdated{
		stateOf(selection.UUID, "1.5", open, 1),
		stateOf(selection.UUID, "1.7", linev1.MarketStatus_MARKET_STATUS_SUSPENDED, 2),
		stateOf(selection.UUID, "1.9", open, 3),
	}
	two, err := money.ParseOdds("2")
	if err != nil {
		t.Fatal(err)
	}
	for round := range 20 {
		line := NewLine(staleAfter, func() time.Time { return now })
		var deliveries []*linev1.LineUpdated
		for _, state := range states {
			for range 1 + rand.IntN(3) {
				deliveries = append(deliveries, state)
			}
		}
		rand.Shuffle(len(deliveries), func(i, j int) { deliveries[i], deliveries[j] = deliveries[j], deliveries[i] })
		for i, delivery := range deliveries {
			if err := line.Apply(delivery, Position{Offset: int64(i), Written: now, End: int64(len(deliveries))}); err != nil {
				t.Fatal(err)
			}
		}
		if refusal, _ := line.Check(selection, money.Odds{}, false); refusal != NotRefused {
			t.Fatalf("round %d: a bet on the selection is refused with %s, want it open at version 3", round, refusal)
		}
		if refusal, current := line.Check(selection, two, false); current.String() != "1.9" {
			t.Fatalf("round %d: a bet at 2 = %s with the odds %s now, want ODDS_CHANGED with 1.9", round, refusal, current)
		}
	}
}

// A message that is no selection's state is ErrInvalidState, which the
// reader sends to the dead-letter topic.
func TestLine_invalidStates(t *testing.T) {
	line := NewLine(staleAfter, time.Now)
	tests := []struct {
		name  string
		state *linev1.LineUpdated
	}{
		{"a selection that is no UUID", func() *linev1.LineUpdated {
			s := stateOf(uuid.Must(uuid.NewV7()), "2", open, 1)
			s.SelectionId = "home"
			return s
		}()},
		{"version zero", stateOf(uuid.Must(uuid.NewV7()), "2", open, 0)},
		{"odds that are no number", stateOf(uuid.Must(uuid.NewV7()), "evens", open, 1)},
		// Below line-service's floor of 1.01: no change of the line, a
		// broken state.
		{"odds of 1", stateOf(uuid.Must(uuid.NewV7()), "1", open, 1)},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := line.Apply(tt.state, Position{Offset: int64(i), End: int64(i + 1)}); !errors.Is(err, ErrInvalidState) {
				t.Errorf("Apply = %v, want ErrInvalidState", err)
			}
		})
	}
}

// The copy's lag is its furthest-behind partition's, and nothing for a
// partition read to its end.
func TestLag(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	line := NewLine(staleAfter, func() time.Time { return now })
	if got := line.Lag(); got != 0 {
		t.Fatalf("Lag of an empty copy = %s, want 0", got)
	}
	// Partition 0 at its end, partition 1 three messages behind, its last
	// message read written now.
	line.Skip(Position{Partition: 0, Offset: 4, Written: now, End: 5})
	line.Skip(Position{Partition: 1, Offset: 1, Written: now, End: 5})
	now = now.Add(7 * time.Second)
	if got := line.Lag(); got != 7*time.Second {
		t.Errorf("Lag = %s, want the 7s of partition 1", got)
	}
	line.Skip(Position{Partition: 1, Offset: 4, Written: now, End: 5})
	if got := line.Lag(); got != 0 {
		t.Errorf("Lag after partition 1 came to its end = %s, want 0", got)
	}
}
