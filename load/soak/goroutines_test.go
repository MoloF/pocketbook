package main

import (
	"slices"
	"strings"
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
	if got, err := goroutineSlope(flat, run); err != nil || got > 1 {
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
	if got, err := goroutineSlope(leak, run); err != nil || got <= 1 {
		t.Fatalf("a leak of 2 goroutines a minute has the slope %.2f, want above the budget of 1", got)
	}
}

// The minima are one for every whole 30 s from the end of the first third to
// the end of the run: a sample after the load, its clients gone, is no
// minimum of the run.
func TestTheMinimaStopWithTheRun(t *testing.T) {
	run := 5 * time.Minute
	leak := samplesOf(func(at time.Duration, _ int) float64 { return 85 + 2*at.Minutes() })
	leak = append(leak, point{at: run + 7*time.Second, value: 30})
	minima := goroutineMinima(leak, run)
	if len(minima) != 6 {
		t.Fatalf("%d minima in the last two thirds of a run of five minutes, want 6: %v", len(minima), minima)
	}
	for _, m := range minima {
		if m.value < 85 || m.at >= run {
			t.Fatalf("the minima are %v: a sample after the run is one of them", minima)
		}
	}
	if got, err := goroutineSlope(leak, run); err != nil || got < 1.9 || got > 2.1 {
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
	// The report shows the minima the slope is taken of.
	if len(measured.GoroutineMinima) != 6 || slices.ContainsFunc(measured.GoroutineMinima, func(m float64) bool { return m != 80 }) {
		t.Fatalf("the minima of BFF in the outcome are %v, want six of 80", measured.GoroutineMinima)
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

// The owner's choice after the soak of CI 49045721503: whole windows of 30 s
// only. In a run of five minutes the judged part starts at 100 s, and the
// last 20 s are no window: with fewer samples their minimum is higher, and
// as a window of its own it lifted a flat count to a slope of 1.043. A flat
// count whose last 20 s sit higher has no slope.
func TestAShortLastWindowIsNoMinimum(t *testing.T) {
	run := 5 * time.Minute
	flat := samplesOf(func(at time.Duration, _ int) float64 {
		if at >= 280*time.Second {
			return 90
		}
		return 85
	})
	for _, m := range goroutineMinima(flat, run) {
		if m.at > 280*time.Second-goroutineWindow/2 {
			t.Fatalf("the minima are %v: the last 20 s of the run are a window of their own", goroutineMinima(flat, run))
		}
	}
	if got, err := goroutineSlope(flat, run); err != nil || got != 0 {
		t.Fatalf("a flat count whose last 20 s sit higher has the slope %.2f, want 0", got)
	}
}

// Review #6 of T-0015: fewer than three minima tell no slope, as too few
// samples of the memory tell none, and the run fails: samples that stop
// halfway through a soak leave windows without a minimum, which would
// otherwise pass with a slope of 0. The smoke of 30 s holds no whole window
// in its last two thirds and has no slope and no error; three minima are
// enough.
func TestTooFewMinimaTellNoSlope(t *testing.T) {
	run := 5 * time.Minute
	stopped := samplesOf(func(time.Duration, int) float64 { return 85 })
	stopped = slices.DeleteFunc(stopped, func(p point) bool { return p.at >= 150*time.Second })
	if minima := goroutineMinima(stopped, run); len(minima) != 2 {
		t.Fatalf("%d minima of samples that stop at 2m30s, want 2 for the test to mean something", len(minima))
	}
	if _, err := goroutineSlope(stopped, run); err == nil || !strings.Contains(err.Error(), "too few") {
		t.Fatalf("the slope of two minima: %v, want an error of too few minima", err)
	}

	three := slices.DeleteFunc(samplesOf(func(time.Duration, int) float64 { return 85 }), func(p point) bool { return p.at >= 190*time.Second })
	if got, err := goroutineSlope(three, run); err != nil || got != 0 {
		t.Fatalf("the slope of three flat minima: %.2f, %v; want 0 and no error", got, err)
	}

	smoke := 30 * time.Second
	if got, err := goroutineSlope(samplesOf(func(time.Duration, int) float64 { return 85 }), smoke); err != nil || got != 0 {
		t.Fatalf("the slope of the smoke: %.2f, %v; want none and no error", got, err)
	}
}
