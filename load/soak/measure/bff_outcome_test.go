package measure_test

import (
	"math"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
)

// What the samples of BFF say reaches its outcome, which the budgets judge:
// a counter of BFF as it stands at the end of the run, a peak at its
// highest over the run. A request the limit let through because Redis did
// not answer, or because no connection of the pool was free in time, has
// to fail the run however few they are.
func TestMeasureBFF_samples(t *testing.T) {
	tests := []struct {
		name string
		// set changes a sample; a counter is changed from the middle of
		// the run to its end, as a counter only grows, a peak in the middle
		// sample alone.
		set     func(*measure.BFFScraped)
		counter bool
		got     func(*measure.BFFOutcome) float64
		want    float64
	}{
		{name: "requests the limit let through, Redis away", set: func(b *measure.BFFScraped) { b.RateLimitFailures = 3 }, counter: true,
			got: func(o *measure.BFFOutcome) float64 { return o.RateLimitFailures }, want: 3},
		{name: "timeouts of the pool of Redis", set: func(b *measure.BFFScraped) { b.PoolTimeouts = 2 }, counter: true,
			got: func(o *measure.BFFOutcome) float64 { return o.RedisPoolTimeouts }, want: 2},
		{name: "token-free requests refused at once", set: func(b *measure.BFFScraped) { b.OpenOverloaded = 118 }, counter: true,
			got: func(o *measure.BFFOutcome) float64 { return o.OpenOverloaded }, want: 118},
		{name: "stalls of the watchdog", set: func(b *measure.BFFScraped) { b.WatchdogStalls = 1 }, counter: true,
			got: func(o *measure.BFFOutcome) float64 { return o.WatchdogStalls }, want: 1},
		{name: "the peak of the memory", set: func(b *measure.BFFScraped) { b.RSSBytes = 90 * measure.MiB },
			got: func(o *measure.BFFOutcome) float64 { return o.MemoryPeakMiB }, want: 90},
		{name: "the peak of the goroutines", set: func(b *measure.BFFScraped) { b.Goroutines = 250 },
			got: func(o *measure.BFFOutcome) float64 { return o.GoroutinesPeak }, want: 250},
		{name: "the peak of the pool of Redis in use", set: func(b *measure.BFFScraped) { b.RedisInUse = 8 },
			got: func(o *measure.BFFOutcome) float64 { return o.RedisPoolPeakShare }, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flat := func(time.Duration) float64 { return 30 }
			samples := measuretest.FiveMinutesOfChainSamples(flat, flat)
			middle := len(samples) / 2
			tt.set(samples[middle].BFF)
			if tt.counter {
				for _, s := range samples[middle+1:] {
					tt.set(s.BFF)
				}
			}
			outcome, err := measure.MeasureBFF(samples, 5*time.Minute)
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
func TestMeasureBFF_keycloakWaits(t *testing.T) {
	flat := func(time.Duration) float64 { return 30 }
	samples := measuretest.FiveMinutesOfChainSamples(flat, flat)
	middle := len(samples) / 2
	for i, s := range samples {
		// 100 quick waits at the sign-ups; then 890 more within 10 ms and
		// 110 that queued up to 750 ms.
		s.BFF.KeycloakWaits = []measure.HistogramBucket{{UpperBound: 0.01, Count: 100}, {UpperBound: 0.75, Count: 100}, {UpperBound: math.Inf(1), Count: 100}}
		if i >= middle {
			s.BFF.KeycloakWaits = []measure.HistogramBucket{{UpperBound: 0.01, Count: 990}, {UpperBound: 0.75, Count: 1100}, {UpperBound: math.Inf(1), Count: 1100}}
		}
	}
	outcome, err := measure.MeasureBFF(samples, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.KeycloakWaits != 1000 || outcome.KeycloakWaitP99Ms != 750 || outcome.KeycloakWaitWorstMs != 750 {
		t.Fatalf("%v waits, p99 %v ms, worst %v ms; want 1000, 750 and 750",
			outcome.KeycloakWaits, outcome.KeycloakWaitP99Ms, outcome.KeycloakWaitWorstMs)
	}
}

// BFF's Redis pool wait is what its two counters gained over the load: the
// waits before it, at the sign-ups, are left out.
func TestMeasureBFF_redisPoolWait(t *testing.T) {
	type counters struct{ waits, seconds float64 }
	tests := []struct {
		name string
		// start is what the counters held at the first samples, end from
		// the middle of the run on.
		start, end       counters
		wantWaits, wantS float64
	}{
		{name: "no wait"},
		{name: "waits in the load", end: counters{40, 1.5}, wantWaits: 40, wantS: 1.5},
		{name: "waits before the load", start: counters{10, 0.25}, end: counters{50, 1.75}, wantWaits: 40, wantS: 1.5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flat := func(time.Duration) float64 { return 30 }
			samples := measuretest.FiveMinutesOfChainSamples(flat, flat)
			for i, s := range samples {
				held := tt.start
				if i >= len(samples)/2 {
					held = tt.end
				}
				s.BFF.RedisWaits, s.BFF.RedisWaitSeconds = held.waits, held.seconds
			}
			outcome, err := measure.MeasureBFF(samples, 5*time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if outcome.RedisPoolWaits != tt.wantWaits || outcome.RedisPoolWaitS != tt.wantS {
				t.Errorf("%v waits, %v s; want %v and %v", outcome.RedisPoolWaits, outcome.RedisPoolWaitS, tt.wantWaits, tt.wantS)
			}
		})
	}
}

// The goroutines of the requests BFF is serving, bff_requests_in_flight, are
// taken off before the floor. A count whose requests in flight never fall
// to zero and grow late in the run has no slope once they are taken off.
func TestMeasureBFF_requestsInFlight(t *testing.T) {
	run := 5 * time.Minute
	var samples []measure.ChainSample
	highest := 0.0
	for i, at := 0, time.Duration(0); at < run; i, at = i+1, at+5*time.Second {
		inFlight := 1 + float64(int(8*at/run)) + float64(i%2)
		samples = append(samples, measure.ChainSample{At: at, BFF: &measure.BFFScraped{
			RSSBytes: 40 * measure.MiB, HeapInuseBytes: 10 * measure.MiB,
			Goroutines: 80 + inFlight, RequestsInFlight: inFlight,
		}})
		highest = max(highest, 80+inFlight)
	}
	measured, err := measure.MeasureBFF(samples, run)
	if err != nil {
		t.Fatal(err)
	}
	if measured.GoroutinesSlopePerMin > 1 {
		t.Fatalf("the goroutines of BFF less its requests in flight have the slope %.2f a minute, want 1 at the most", measured.GoroutinesSlopePerMin)
	}
	if measured.GoroutinesPeak != highest {
		t.Fatalf("the peak of the goroutines of BFF is %v, want the highest sample itself, %v", measured.GoroutinesPeak, highest)
	}
	// The report shows the floor the slope is taken of at both ends.
	if measured.GoroutinesFloorStart != 80 || measured.GoroutinesFloorEnd != 80 {
		t.Fatalf("the floor of BFF is %v at the start and %v at the end, want 80 at both", measured.GoroutinesFloorStart, measured.GoroutinesFloorEnd)
	}
}

// A goroutine BFF leaves behind, two a minute, still fails with its
// requests in flight taken off: the leak lifts the floor, the requests do
// not hide it.
func TestMeasureBFF_leak(t *testing.T) {
	run := 5 * time.Minute
	var samples []measure.ChainSample
	for i, at := 0, time.Duration(0); at < run; i, at = i+1, at+5*time.Second {
		inFlight := float64(i % 4)
		samples = append(samples, measure.ChainSample{At: at, BFF: &measure.BFFScraped{
			RSSBytes: 40 * measure.MiB, HeapInuseBytes: 10 * measure.MiB,
			Goroutines: 80 + 2*at.Minutes() + inFlight, RequestsInFlight: inFlight,
		}})
	}
	measured, err := measure.MeasureBFF(samples, run)
	if err != nil {
		t.Fatal(err)
	}
	if measured.GoroutinesSlopePerMin <= 1 {
		t.Fatalf("a leak of BFF of 2 goroutines a minute has the slope %.2f, want above the budget of 1", measured.GoroutinesSlopePerMin)
	}
}

// A connection BFF keeps open for the last minute and a half, two goroutines
// of its transport to Keycloak, is no leak: it lifts the floor by two for
// that time, and the slope stays within the budget.
func TestMeasureBFF_lateStep(t *testing.T) {
	run := 5 * time.Minute
	var samples []measure.ChainSample
	for i, at := 0, time.Duration(0); at < run; i, at = i+1, at+5*time.Second {
		inFlight := float64(i % 4)
		goroutines := 80 + inFlight
		if at >= 210*time.Second {
			goroutines += 2
		}
		samples = append(samples, measure.ChainSample{At: at, BFF: &measure.BFFScraped{
			RSSBytes: 40 * measure.MiB, HeapInuseBytes: 10 * measure.MiB,
			Goroutines: goroutines, RequestsInFlight: inFlight,
		}})
	}
	measured, err := measure.MeasureBFF(samples, run)
	if err != nil {
		t.Fatal(err)
	}
	if measured.GoroutinesSlopePerMin > 1 {
		t.Fatalf("two goroutines of BFF more over the last 90 s have the slope %.2f a minute, want 1 at the most", measured.GoroutinesSlopePerMin)
	}
	// The report shows the step in the ends of the floor.
	if measured.GoroutinesFloorStart != 80 || measured.GoroutinesFloorEnd != 82 {
		t.Fatalf("the floor of BFF is %v at the start and %v at the end, want 80 and 82", measured.GoroutinesFloorStart, measured.GoroutinesFloorEnd)
	}
}
