package measure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// PlayerProcess is player-service, as the report and the per-process checks
// name it. A run's players sign up through BFF with the run's marker in
// their name, email and document number, which the canary looks for once the
// run has stopped.
const PlayerProcess = "player-service"

// PlayerPool is the name the pool of player-service is reported under.
const PlayerPool = "player"

// PlayerScraped is what one reading of the /metrics of player-service says.
type PlayerScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	Goroutines     float64
	// HeapInuseBytes and HeapAllocBytes are the heap of the Go runtime: the
	// spans in use and the bytes of live and not yet collected objects. A
	// heap that stands while the RSS climbs is the runtime and its pages,
	// not objects the service keeps.
	HeapInuseBytes float64
	HeapAllocBytes float64
	// RuntimeReserveBytes is the reserve of its Go runtime: the free heap it
	// keeps and the stacks of its goroutines (runtimeReserve).
	RuntimeReserveBytes float64
	WatchdogStalls      float64
	// OutboxAge is outbox_oldest_age_seconds of its relay.
	OutboxAge float64
	// The one pool of the service: in use, its size, and how long its
	// acquires waited in all since the start.
	PoolAcquired    float64
	PoolMax         float64
	PoolWaitSeconds float64
}

// ScrapePlayer reads the state of player-service from its /metrics.
func ScrapePlayer(ctx context.Context, client *http.Client, metricsURL string) (PlayerScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return PlayerScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parsePlayerMetrics(response.Body)
}

// parsePlayerMetrics takes what the harness follows of player-service out of
// a response in the Prometheus text format. Every gauge must be there.
func parsePlayerMetrics(body io.Reader) (PlayerScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return PlayerScraped{}, err
	}
	var state PlayerScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_goroutines", &state.Goroutines},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_memstats_heap_alloc_bytes", &state.HeapAllocBytes},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return PlayerScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return PlayerScraped{}, err
	}
	if state.PoolAcquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", PlayerPool); err != nil {
		return PlayerScraped{}, err
	}
	if state.PoolMax, err = labeledGauge(families, "db_pool_max_connections", "pool", PlayerPool); err != nil {
		return PlayerScraped{}, err
	}
	if state.PoolWaitSeconds, err = labeledCounter(families, "db_pool_acquire_wait_seconds_total", "pool", PlayerPool); err != nil {
		return PlayerScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}

// PlayerMeasured is what the players of the run came to, apart from the
// process of player-service.
type PlayerMeasured struct {
	Registered   int     `json:"registered"`
	Erased       int     `json:"erased"`
	LimitsSet    int     `json:"limits_set"`
	LimitChanges int     `json:"limit_changes"`
	Reads        int     `json:"reads"`
	LatencyMs    Latency `json:"latency_ms"`
	// SignIns are the sign-ins by an email through POST /signin, at the
	// sign-up and under the load, their repeats among them, and
	// SigninLatencyMs their time.
	SignIns         int     `json:"sign_ins"`
	SigninLatencyMs Latency `json:"signin_latency_ms"`
	// SignUpRetries, EraseRetries, SigninRetries and RefreshRetries are the
	// repeats of POST /signup, DELETE /me, POST /signin and POST
	// /token/refresh after a 503, as a client repeats them: they are no
	// errors, unless the last try fails too.
	SignUpRetries  int `json:"signup_retries"`
	EraseRetries   int `json:"erase_retries"`
	SigninRetries  int `json:"signin_retries"`
	RefreshRetries int `json:"refresh_retries"`
	// EventsExpected are the versions the calls of the harness caused,
	// EventsLost those the reader of player.events did not see.
	EventsExpected       int    `json:"events_expected"`
	EventsLost           int    `json:"events_lost"`
	ProjectionMismatches int    `json:"projection_mismatches"`
	FirstProblem         string `json:"first_problem,omitempty"`
}

// PlayerOutcome is what player-service and the players of the run came to:
// its process, its outbox and its pool from the samples of the chain, the
// rest from the calls of the harness, player.events and the projection.
type PlayerOutcome struct {
	PlayerMeasured
	MemoryOutcome
	GoroutinesSlopePerMin float64 `json:"goroutines_slope_per_min"`
	GoroutinesPeak        float64 `json:"goroutines_peak"`
	WatchdogStalls        float64 `json:"watchdog_stalls"`
	OutboxAgeWorstS       float64 `json:"outbox_age_worst_s"`
	PoolPeakShare         float64 `json:"pool_peak_share"`
	// PoolAcquireWaitS is how long the acquires of its pool waited for a
	// connection over the run, in seconds: the last sample less the first.
	PoolAcquireWaitS float64 `json:"pool_acquire_wait_s"`
}

// FromSamples fills in what the samples of the chain say of player-service.
func (o *PlayerOutcome) FromSamples(samples []ChainSample, run time.Duration) error {
	memory := memoryTrack{goRuntime: true}
	var goroutines []point
	first, last := -1.0, 0.0
	for _, s := range samples {
		p := s.Player
		if p == nil {
			continue
		}
		memory.add(s.At, memoryReading{rss: p.RSSBytes, footprint: p.FootprintBytes, heap: p.HeapInuseBytes, reserve: p.RuntimeReserveBytes})
		goroutines = append(goroutines, point{at: s.At, value: p.Goroutines})
		o.GoroutinesPeak = max(o.GoroutinesPeak, p.Goroutines)
		o.WatchdogStalls = max(o.WatchdogStalls, p.WatchdogStalls)
		o.OutboxAgeWorstS = max(o.OutboxAgeWorstS, p.OutboxAge)
		if p.PoolMax > 0 {
			o.PoolPeakShare = max(o.PoolPeakShare, p.PoolAcquired/p.PoolMax)
		}
		if first < 0 {
			first = p.PoolWaitSeconds
		}
		last = p.PoolWaitSeconds
	}
	if first >= 0 {
		o.PoolAcquireWaitS = last - first
	}
	var ok bool
	if o.MemoryOutcome, ok = memory.result(run); !ok {
		return fmt.Errorf("%d samples of the memory of player-service in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	var err error
	if o.GoroutinesSlopePerMin, _, err = goroutineSlope(goroutines, run); err != nil {
		return fmt.Errorf("player-service: %w", err)
	}
	return nil
}
