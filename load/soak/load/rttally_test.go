package load

import (
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// The clients come to their numbers: a delta against the timestamp of its
// state in line.odds, an event against the answer to its bet, and an event a
// connected player did not get is missed.
func TestMeasured_deltasAndEvents(t *testing.T) {
	start := time.Now()
	p, _ := testPlayer()
	p.noteReady(start)
	rt := p.rt
	rt.players = map[string]*rtPlayer{p.id: p}
	rt.baseline, rt.goroutinesEnd = 30, 34
	rt.tally.delta("s1", 2, start.Add(15*time.Millisecond))
	rt.tally.delta("s9", 1, start)
	rt.tally.event("b1", start.Add(2*time.Second+100*time.Millisecond))
	rt.bets = newBetTally()
	rt.bets.placedBy = map[string]acceptedBet{
		"b1": {player: p.id, sent: start.Add(time.Second)},
		"b2": {player: p.id, sent: start.Add(time.Second)},
	}
	rt.bets.accepted = map[string]time.Time{"b1": start.Add(2 * time.Second), "b2": start.Add(2 * time.Second)}

	o := rt.Measured([]measure.LineRecord{{At: start, Selection: "s1", Version: 2}})
	if o.Deltas != 2 || o.DeltasUnmatched != 1 || o.DeltaLatencyMs.P50 != 15 {
		t.Errorf("deltas %d, unmatched %d, p50 %v ms; want 2, 1 and 15", o.Deltas, o.DeltasUnmatched, o.DeltaLatencyMs.P50)
	}
	if o.EventsExpected != 2 || o.EventsMissed != 1 || o.EventLatencyMs.P50 != 100 {
		t.Errorf("events expected %d, missed %d, p50 %v ms; want 2, 1 and 100", o.EventsExpected, o.EventsMissed, o.EventLatencyMs.P50)
	}
	if o.GoroutinesEndExcess != 4 {
		t.Errorf("goroutines end excess = %v, want 4", o.GoroutinesEndExcess)
	}
}
