package main

import (
	"math"
	"testing"
	"time"
)

// What the samples of BFF say reaches its outcome, which the budgets judge:
// a counter of BFF as it stands at the end of the run, a peak at its
// highest over the run. A request the limit let through because Redis did
// not answer, or because no connection of the pool was free in time, has
// to fail the run however few they are.
func TestTheSamplesOfBFFReachItsOutcome(t *testing.T) {
	tests := []struct {
		name string
		// set changes a sample; a counter is changed from the middle of
		// the run to its end, as a counter only grows, a peak in the middle
		// sample alone.
		set     func(*bffScraped)
		counter bool
		got     func(*bffOutcome) float64
		want    float64
	}{
		{name: "requests the limit let through, Redis away", set: func(b *bffScraped) { b.RateLimitFailures = 3 }, counter: true,
			got: func(o *bffOutcome) float64 { return o.RateLimitFailures }, want: 3},
		{name: "timeouts of the pool of Redis", set: func(b *bffScraped) { b.PoolTimeouts = 2 }, counter: true,
			got: func(o *bffOutcome) float64 { return o.RedisPoolTimeouts }, want: 2},
		{name: "token-free requests refused at once", set: func(b *bffScraped) { b.OpenOverloaded = 118 }, counter: true,
			got: func(o *bffOutcome) float64 { return o.OpenOverloaded }, want: 118},
		{name: "stalls of the watchdog", set: func(b *bffScraped) { b.WatchdogStalls = 1 }, counter: true,
			got: func(o *bffOutcome) float64 { return o.WatchdogStalls }, want: 1},
		{name: "the peak of the memory", set: func(b *bffScraped) { b.RSSBytes = 90 * bytesInMiB },
			got: func(o *bffOutcome) float64 { return o.MemoryPeakMiB }, want: 90},
		{name: "the peak of the goroutines", set: func(b *bffScraped) { b.Goroutines = 250 },
			got: func(o *bffOutcome) float64 { return o.GoroutinesPeak }, want: 250},
		{name: "the peak of the pool of Redis in use", set: func(b *bffScraped) { b.RedisInUse = 8 },
			got: func(o *bffOutcome) float64 { return o.RedisPoolPeakShare }, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flat := func(time.Duration) float64 { return 30 }
			samples := fiveMinutesOfChainSamples(flat, flat)
			middle := len(samples) / 2
			tt.set(samples[middle].BFF)
			if tt.counter {
				for _, s := range samples[middle+1:] {
					tt.set(s.BFF)
				}
			}
			outcome, err := measureBFF(samples, 5*time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if got := tt.got(outcome); got != tt.want {
				t.Errorf("the outcome of BFF says %v, want %v from its samples", got, tt.want)
			}
		})
	}
}

// BFF's wait for a Keycloak connection is what its histogram gained over
// the load: the calls before the load, at the sign-ups, do not count.
func TestTheKeycloakWaitsOfBFFOverTheLoad(t *testing.T) {
	flat := func(time.Duration) float64 { return 30 }
	samples := fiveMinutesOfChainSamples(flat, flat)
	middle := len(samples) / 2
	for i, s := range samples {
		// 100 quick waits at the sign-ups; then 890 more within 10 ms and
		// 110 that queued up to 750 ms.
		s.BFF.KeycloakWaits = []histogramBucket{{0.01, 100}, {0.75, 100}, {math.Inf(1), 100}}
		if i >= middle {
			s.BFF.KeycloakWaits = []histogramBucket{{0.01, 990}, {0.75, 1100}, {math.Inf(1), 1100}}
		}
	}
	outcome, err := measureBFF(samples, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.KeycloakWaits != 1000 || outcome.KeycloakWaitP99Ms != 750 || outcome.KeycloakWaitWorstMs != 750 {
		t.Fatalf("%v waits, p99 %v ms, worst %v ms; want 1000, 750 and 750",
			outcome.KeycloakWaits, outcome.KeycloakWaitP99Ms, outcome.KeycloakWaitWorstMs)
	}
}
