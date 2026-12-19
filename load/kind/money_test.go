package main

import "testing"

// Bets cut off in flight when a step or the run ends may be placed or not:
// placed, they are no unexpected bets; and a lost bet shows whenever the
// database has fewer than k6 saw accepted.
func TestMoneyOutcome_tally(t *testing.T) {
	tests := []struct {
		name string
		// inDatabase and placedUnanswered are the bets of the run in the
		// database, and of those the ones under the key of a failed request.
		inDatabase, placedUnanswered int64
		counted                      betCounts
		wantLost, wantUnexpected     int64
	}{
		{name: "every bet as k6 saw it", inDatabase: 100, counted: betCounts{accepted: 100}},
		{name: "a failed request placed", inDatabase: 101, placedUnanswered: 1, counted: betCounts{accepted: 100}},
		{name: "a bet lost", inDatabase: 99, counted: betCounts{accepted: 100}, wantLost: 1},
		{name: "interrupted bets placed", inDatabase: 103, counted: betCounts{accepted: 100, interrupted: 5}},
		{name: "interrupted bets not placed", inDatabase: 100, counted: betCounts{accepted: 100, interrupted: 5}},
		{name: "more than the interrupted placed", inDatabase: 107, counted: betCounts{accepted: 100, interrupted: 5}, wantUnexpected: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := moneyOutcome{BetsInDatabase: tt.inDatabase, PlacedUnanswered: tt.placedUnanswered}
			o.tally(tt.counted)
			if o.BetsLost != tt.wantLost || o.BetsUnexpected != tt.wantUnexpected || o.BetsInterrupted != tt.counted.interrupted {
				t.Errorf("lost %d, unexpected %d, interrupted %d; want %d, %d and %d",
					o.BetsLost, o.BetsUnexpected, o.BetsInterrupted, tt.wantLost, tt.wantUnexpected, tt.counted.interrupted)
			}
		})
	}
}
