package main

import (
	"testing"
	"time"
)

// T-0015, round 3 (tester), PR-100308: the heap in use of the Go runtime
// has a budget of its own on both OSes, read from the samples of
// player-service and judged against that budget. A footprint that stands at
// 20 MiB and a heap that grows 2 MiB a minute give a heap slope of 2, and a
// heap budget of 1 fails the run on the heap alone, under a memory budget of
// 5 that the heap would pass.
func TestAGrowingHeapOfPlayerServiceFailsItsBudget(t *testing.T) {
	defer func(was bool) { footprintMeasured = was }(footprintMeasured)
	footprintMeasured = true
	run := 5 * time.Minute
	var samples []chainSample
	for at := time.Duration(0); at <= run; at += 5 * time.Second {
		samples = append(samples, chainSample{At: at, Player: &playerScraped{
			RSSBytes: 40 * bytesInMiB, FootprintBytes: 20 * bytesInMiB,
			HeapInuseBytes: (8 + 2*at.Minutes()) * bytesInMiB, Goroutines: 50,
		}})
	}
	var player playerOutcome
	if err := player.fromSamples(samples, run); err != nil {
		t.Fatal(err)
	}
	if !near(player.HeapSlopeMiBPerMin, 2) || !near(player.MemorySlopeMiBPerMin, 0) || player.HeapPeakMiB != 18 {
		t.Fatalf("player-service: heap slope %v and peak %v, memory slope %v; want 2, 18 and 0",
			player.HeapSlopeMiBPerMin, player.HeapPeakMiB, player.MemorySlopeMiBPerMin)
	}

	checks := judge(budgets{PlayerMemorySlopeMiBPerMin: value(5), PlayerHeapSlopeMiBPerMin: value(1)}, outcome{Player: &player})
	if got := failed(checks); got != "player heap slope" {
		t.Fatalf("the checks %+v exceeded %q, want the heap slope of player-service alone", checks, got)
	}
}
