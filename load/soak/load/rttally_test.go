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

	o := rt.Measured([]measure.LineRecord{{At: start, Selection: "s1", Version: 2}}, start)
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

// A delta is timed only when line.odds got its state from the load's start
// on: the clients connect before it and run through the site's warm-up,
// and after it until they go.
func TestMeasured_deltaWindow(t *testing.T) {
	loadStarted := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name       string
		written    time.Time
		wantBefore int
		wantMs     float64
	}{
		{name: "a state written before the load", written: loadStarted.Add(-time.Second), wantBefore: 1},
		{name: "a state written at the load's start", written: loadStarted, wantMs: 900},
		{name: "a state written after the load", written: loadStarted.Add(6 * time.Minute), wantMs: 900},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := &Realtime{tally: newRealtimeTally(), bets: newBetTally()}
			rt.tally.delta("s1", 3, tt.written.Add(900*time.Millisecond))
			o := rt.Measured([]measure.LineRecord{{At: tt.written, Selection: "s1", Version: 3}}, loadStarted)
			if o.Deltas != 1 || o.DeltasBeforeLoad != tt.wantBefore {
				t.Errorf("deltas %d, before the load %d; want 1 and %d", o.Deltas, o.DeltasBeforeLoad, tt.wantBefore)
			}
			if o.DeltaLatencyMs.P50 != tt.wantMs || o.DeltaLatencyMs.P99 != tt.wantMs {
				t.Errorf("delta latency p50 %v, p99 %v ms; want %v", o.DeltaLatencyMs.P50, o.DeltaLatencyMs.P99, tt.wantMs)
			}
		})
	}
}
