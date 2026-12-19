package measure

import (
	"fmt"
	"time"
)

// keycloakWaitBeyondMs is the wait a run reports past the last bound of
// BFF's histogram, 2.5 s, which only a longer BFF_KEYCLOAK_TIMEOUT allows.
const keycloakWaitBeyondMs = 5000

// BFFOutcome is what the samples of BFF showed: its process as that of the
// service, the stalls of its watchdog, which watchdog_stalls counts with
// the others, and its Redis pool, judged by its wait.
type BFFOutcome struct {
	MemoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	// GoroutinesFloorStart and GoroutinesFloorEnd are the floor the slope
	// is taken of, the goroutines less the requests in flight, at the
	// start and at the end of the last two thirds.
	GoroutinesFloorStart float64 `json:"goroutines_floor_start"`
	GoroutinesFloorEnd   float64 `json:"goroutines_floor_end"`
	GoroutinesPeak       float64 `json:"goroutines_peak"`
	WatchdogStalls       float64 `json:"watchdog_stalls"`
	RedisPoolPeakShare   float64 `json:"redis_pool_peak_share"`
	// RateLimitFailures and RedisPoolTimeouts are the counters of BFF at
	// their highest: BFF starts with the run, so they count the run. Each
	// is a request the limit let through uncounted.
	RateLimitFailures float64 `json:"rate_limit_failures"`
	RedisPoolTimeouts float64 `json:"redis_pool_timeouts"`
	// RedisPoolWaits and RedisPoolWaitS are the requests that waited for a
	// Redis pool turn over the run and got it, and how long they waited in
	// all, in seconds: the last sample less the first.
	RedisPoolWaits float64 `json:"redis_pool_waits"`
	RedisPoolWaitS float64 `json:"redis_pool_wait_s"`
	// The load's Keycloak calls: how many waited for a connection, the wait
	// at p99 and worst, each a histogram bound, so at most that; and the
	// token-free requests refused at once, BFF_OPEN_MAX_IN_FLIGHT full.
	// Nothing judges them.
	KeycloakWaits       float64 `json:"keycloak_connection_waits"`
	KeycloakWaitP99Ms   float64 `json:"keycloak_connection_wait_p99_ms"`
	KeycloakWaitWorstMs float64 `json:"keycloak_connection_wait_worst_ms"`
	OpenOverloaded      float64 `json:"open_overloaded"`
}

// measureBFF fills in what the samples of the chain say of BFF: the ones
// taken while it ran.
func measureBFF(samples []ChainSample, run time.Duration) (*BFFOutcome, error) {
	var b BFFOutcome
	memory := memoryTrack{goRuntime: true}
	var goroutines []Point
	var first, last *BFFScraped
	for _, s := range samples {
		if s.BFF == nil {
			continue
		}
		if first == nil {
			first = s.BFF
		}
		last = s.BFF
		memory.add(s.At, memoryReading{rss: s.BFF.RSSBytes, footprint: s.BFF.FootprintBytes, heap: s.BFF.HeapInuseBytes, reserve: s.BFF.RuntimeReserveBytes})
		// Every request BFF is serving holds goroutines while it is
		// served: they are taken off before the floor, as the owner
		// decided.
		goroutines = append(goroutines, Point{At: s.At, Value: s.BFF.Goroutines - s.BFF.RequestsInFlight})
		b.GoroutinesPeak = max(b.GoroutinesPeak, s.BFF.Goroutines)
		b.WatchdogStalls = max(b.WatchdogStalls, s.BFF.WatchdogStalls)
		b.RateLimitFailures = max(b.RateLimitFailures, s.BFF.RateLimitFailures)
		b.RedisPoolTimeouts = max(b.RedisPoolTimeouts, s.BFF.PoolTimeouts)
		if s.BFF.RedisMax > 0 {
			b.RedisPoolPeakShare = max(b.RedisPoolPeakShare, s.BFF.RedisInUse/s.BFF.RedisMax)
		}
	}
	if first != nil {
		b.overTheLoad(first, last)
	}
	var ok bool
	if b.MemoryOutcome, ok = memory.result(run); !ok {
		return nil, fmt.Errorf("%d samples of the memory of BFF in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	var floor []Point
	if b.GoroutinesSlopePerMin, floor, err = goroutineSlope(goroutines, run); err != nil {
		return nil, fmt.Errorf("BFF: %w", err)
	}
	b.GoroutinesFloorStart, b.GoroutinesFloorEnd = floorEnds(floor)
	return &b, nil
}

// overTheLoad takes what BFF's counters gained between its first sample and
// its last: the calls before the load, at the sign-ups, are left out.
func (o *BFFOutcome) overTheLoad(first, last *BFFScraped) {
	o.RedisPoolWaits = last.RedisWaits - first.RedisWaits
	o.RedisPoolWaitS = last.RedisWaitSeconds - first.RedisWaitSeconds
	o.OpenOverloaded = last.OpenOverloaded - first.OpenOverloaded
	o.KeycloakWaitP99Ms, o.KeycloakWaitWorstMs = boundsMs(first.KeycloakWaits, last.KeycloakWaits, keycloakWaitBeyondMs)
	if n := len(last.KeycloakWaits); n > 0 && n == len(first.KeycloakWaits) {
		o.KeycloakWaits = last.KeycloakWaits[n-1].Count - first.KeycloakWaits[n-1].Count
	}
}
