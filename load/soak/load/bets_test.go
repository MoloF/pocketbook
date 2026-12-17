package load

import (
	"testing"
	"time"

	"github.com/google/uuid"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// A bet is placed against the line the harness has read from line.odds — its
// odds and the version of those odds, whatever the status of the selection.
// Now and then it asks for odds above the line, or names a selection the
// service does not know.
func TestNextBet_followsTheLine(t *testing.T) {
	watch := &measure.LineWatch{}
	line := []measure.LineRecord{
		{Selection: "s1", Event: "e1", Market: "m1", Odds: "1.85", Status: linev1.MarketStatus_MARKET_STATUS_OPEN, Version: 3},
		{Selection: "s2", Event: "e1", Market: "m1", Odds: "2.40", Status: linev1.MarketStatus_MARKET_STATUS_SUSPENDED, Version: 7},
		{Selection: "s3", Event: "e2", Market: "m1", Odds: "9.99", Status: linev1.MarketStatus_MARKET_STATUS_CLOSED, Version: 2},
	}
	states := map[string]measure.LineRecord{}
	for _, record := range line {
		watch.Apply(record, time.Now())
		states[record.Selection] = record
	}
	stranger := uuid.Must(uuid.NewV7())
	load := newBetLoad(nil, uuid.Must(uuid.NewV7()), watch, newBetTally(), []uuid.UUID{uuid.Must(uuid.NewV7())}, []uuid.UUID{stranger})

	var asked, above, below, refusing, unknown, strangers int
	for range 2000 {
		req, _ := load.nextBet()
		// A player the service does not know is a stranger of the run: BFF
		// takes its token, and the service refuses its bet.
		switch req.GetPlayerId() {
		case load.players[0].id.String():
		case stranger.String():
			strangers++
		default:
			t.Fatalf("a bet of the player %s, who is no user of the run", req.GetPlayerId())
		}
		selection := req.GetSelections()[0]
		state, inTheLine := states[selection.GetSelectionId()]
		if req.GetRefuseHigherOdds() {
			refusing++
		}
		switch {
		case !inTheLine:
			unknown++
			continue
		case selection.GetOdds() == state.Odds:
			asked++
		case selection.GetOdds() == aboveTheLine(state.Odds):
			above++
		case req.GetRefuseHigherOdds() && selection.GetOdds() == belowTheLine(state.Odds):
			below++
		default:
			t.Fatalf("a bet on %s asks for the odds %s, which the line has as %s",
				state.Selection, selection.GetOdds(), state.Odds)
		}
		if selection.GetOddsVersion() != state.Version {
			t.Fatalf("a bet on %s names the version %d, which the line has as %d",
				state.Selection, selection.GetOddsVersion(), state.Version)
		}
	}
	// 5% of the bets ask for odds above the line and 1% name a selection
	// nobody knows; 10% refuse higher odds, half of them asking for odds
	// below the line, a step lower, only with the flag: the shares are far
	// enough from zero to show in 2000 bets, and the rest take the line as
	// it is.
	if asked == 0 || above == 0 || below == 0 || refusing == 0 || unknown == 0 || strangers == 0 {
		t.Errorf("2000 bets: %d at the odds of the line, %d above them, %d below them, %d refusing higher odds, %d on a selection nobody knows, %d of a stranger; want some of each",
			asked, above, below, refusing, unknown, strangers)
	}
}

// The odds a bet asks for above the line are a decimal number with two
// places, never a float.
func TestAboveTheLine(t *testing.T) {
	tests := []struct{ odds, want string }{
		{odds: "1.85", want: "1.90"},
		{odds: "1.95", want: "2.00"},
		{odds: "2", want: "2.05"},
		{odds: "10.00", want: "10.05"},
		{odds: "1.10", want: "1.15"},
		// Odds the harness could not read go out as they came, and the
		// service answers them.
		{odds: "", want: ""},
		{odds: "what", want: "what"},
	}
	for _, tt := range tests {
		t.Run(tt.odds, func(t *testing.T) {
			if got := aboveTheLine(tt.odds); got != tt.want {
				t.Errorf("aboveTheLine(%q) = %q, want %q", tt.odds, got, tt.want)
			}
		})
	}
}

// A bet asking for odds below the line is a step below, with two places, and
// odds a step would bring to 1 or below are left as they are.
func TestBelowTheLine(t *testing.T) {
	for in, want := range map[string]string{"1.85": "1.80", "2": "1.95", "1.05": "1.05", "1.04": "1.04", "x": "x"} {
		if got := belowTheLine(in); got != want {
			t.Errorf("belowTheLine(%s) = %s, want %s", in, got, want)
		}
	}
}
