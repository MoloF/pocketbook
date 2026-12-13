package main

import (
	"testing"
	"time"
)

// samplesOf is a series of a five-minute run sampled every 5 s.
func samplesOf(value func(at time.Duration, i int) float64) []point {
	var points []point
	for i, at := 0, time.Duration(0); at < 5*time.Minute; i, at = i+1, at+5*time.Second {
		points = append(points, point{at: at, value: value(at, i)})
	}
	return points
}

// The owner's measure of the goroutines (round 4 of T-0015): a flat count
// that requests in flight lift in two samples of three, more of them late in
// the run, has no slope by the minimum of every 30 s, while the samples
// themselves climb above the budget of 1 a minute.
func TestRequestsInFlightMakeNoSlopeOfTheGoroutines(t *testing.T) {
	run := 5 * time.Minute
	flat := samplesOf(func(at time.Duration, i int) float64 {
		if i%3 == 0 {
			return 85
		}
		return 85 + 1 + float64(int(10*at/run))
	})
	if raw, _ := theilSen(lastTwoThirds(flat, run)); raw <= 1 {
		t.Fatalf("the samples climb %.2f a minute, want above 1 for the test to mean something", raw)
	}
	if got := goroutineSlope(flat, run); got > 1 {
		t.Fatalf("a flat count lifted by requests in flight has the slope %.2f a minute, want 1 at the most", got)
	}
}

// A real leak still fails: two goroutines a minute under a noise of three
// either way lift the minimum of every 30 s by two a minute.
func TestALeakOfTwoGoroutinesAMinuteIsCaught(t *testing.T) {
	run := 5 * time.Minute
	noise := uint64(12345)
	leak := samplesOf(func(at time.Duration, _ int) float64 {
		noise = (1103515245*noise + 12345) % (1 << 31)
		return 85 + 2*at.Minutes() + float64(noise%7) - 3
	})
	if got := goroutineSlope(leak, run); got <= 1 {
		t.Fatalf("a leak of 2 goroutines a minute has the slope %.2f, want above the budget of 1", got)
	}
}

// The minima are one for every 30 s from the end of the first third to the
// end of the run: a sample after the load, its clients gone, is no minimum of
// the run.
func TestTheMinimaStopWithTheRun(t *testing.T) {
	run := 5 * time.Minute
	leak := samplesOf(func(at time.Duration, _ int) float64 { return 85 + 2*at.Minutes() })
	leak = append(leak, point{at: run + 7*time.Second, value: 30})
	minima := goroutineMinima(leak, run)
	if len(minima) != 7 {
		t.Fatalf("%d minima in the last two thirds of a run of five minutes, want 7: %v", len(minima), minima)
	}
	for _, m := range minima {
		if m.value < 85 || m.at >= run {
			t.Fatalf("the minima are %v: a sample after the run is one of them", minima)
		}
	}
	if got := goroutineSlope(leak, run); got < 1.9 || got > 2.1 {
		t.Fatalf("a leak of 2 a minute has the slope %.2f, want 2", got)
	}
}

// BFF: the goroutines of the requests it is serving, bff_requests_in_flight,
// are taken off before the minimum. A count whose requests in flight never
// fall to zero and grow late in the run has no slope once they are taken off.
func TestTheRequestsBFFServesAreTakenOffItsGoroutines(t *testing.T) {
	run := 5 * time.Minute
	var samples []chainSample
	highest := 0.0
	for i, at := 0, time.Duration(0); at < run; i, at = i+1, at+5*time.Second {
		inFlight := 1 + float64(int(8*at/run)) + float64(i%2)
		samples = append(samples, chainSample{At: at, BFF: &bffScraped{
			RSSBytes: 40 * bytesInMiB, HeapInuseBytes: 10 * bytesInMiB,
			Goroutines: 80 + inFlight, RequestsInFlight: inFlight,
		}})
		highest = max(highest, 80+inFlight)
	}
	measured, err := measureBFF(samples, run)
	if err != nil {
		t.Fatal(err)
	}
	if measured.GoroutinesSlopePerMin > 1 {
		t.Fatalf("the goroutines of BFF less its requests in flight have the slope %.2f a minute, want 1 at the most", measured.GoroutinesSlopePerMin)
	}
	if measured.GoroutinesPeak != highest {
		t.Fatalf("the peak of the goroutines of BFF is %v, want the highest sample itself, %v", measured.GoroutinesPeak, highest)
	}
}

// A goroutine BFF leaves behind, two a minute, still fails with its
// requests in flight taken off: the leak lifts the minima, the requests do
// not hide it.
func TestALeakOfBFFIsCaughtUnderItsRequests(t *testing.T) {
	run := 5 * time.Minute
	var samples []chainSample
	for i, at := 0, time.Duration(0); at < run; i, at = i+1, at+5*time.Second {
		inFlight := float64(i % 4)
		samples = append(samples, chainSample{At: at, BFF: &bffScraped{
			RSSBytes: 40 * bytesInMiB, HeapInuseBytes: 10 * bytesInMiB,
			Goroutines: 80 + 2*at.Minutes() + inFlight, RequestsInFlight: inFlight,
		}})
	}
	measured, err := measureBFF(samples, run)
	if err != nil {
		t.Fatal(err)
	}
	if measured.GoroutinesSlopePerMin <= 1 {
		t.Fatalf("a leak of BFF of 2 goroutines a minute has the slope %.2f, want above the budget of 1", measured.GoroutinesSlopePerMin)
	}
}
