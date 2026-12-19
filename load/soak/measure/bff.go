package measure

import (
	"context"
	"io"
	"net/http"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// BFFProcess is BFF, as the report and the checks per process name it. With
// bets, every request of the scenario goes through it as a client sends one;
// the samples of the chain read its process.
const BFFProcess = "bff"

// BFFRedisPool is the name BFF's Redis pool is reported under.
const BFFRedisPool = "bff redis"

// BFFScraped is what the harness follows of BFF: its process, its watchdog
// stalls and its Redis user's pool, with the two counters of requests the
// limit let through uncounted: Redis did not answer, or no pool connection
// was free in time.
type BFFScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	// RuntimeReserveBytes is the reserve of its Go runtime: the free heap it
	// keeps and the stacks of its goroutines (runtimeReserve).
	RuntimeReserveBytes float64
	Goroutines          float64
	// RequestsInFlight is bff_requests_in_flight: the requests BFF is
	// serving, which the slope of its goroutines leaves out.
	RequestsInFlight  float64
	WatchdogStalls    float64
	RedisInUse        float64
	RedisMax          float64
	RateLimitFailures float64
	PoolTimeouts      float64
	// RedisWaits and RedisWaitSeconds count the requests that waited for a
	// Redis pool turn and got it, and their time in all.
	RedisWaits       float64
	RedisWaitSeconds float64
	// OpenOverloaded counts the token-free requests BFF answered 503 at once,
	// its BFF_OPEN_MAX_IN_FLIGHT full; KeycloakWaits is the histogram of its
	// calls' waits for a Keycloak connection. Both count from BFF's start.
	OpenOverloaded float64
	KeycloakWaits  []HistogramBucket
}

// ScrapeBFF reads the state of BFF from its /metrics.
func ScrapeBFF(ctx context.Context, client *http.Client, metricsURL string) (BFFScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return BFFScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseBFFMetrics(response.Body)
}

// parseBFFMetrics takes what the harness follows of BFF out of a response in
// the Prometheus text format. Every gauge must be there, as with the
// service.
func parseBFFMetrics(body io.Reader) (BFFScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return BFFScraped{}, err
	}
	var state BFFScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"bff_requests_in_flight", &state.RequestsInFlight},
		{"bff_redis_pool_in_use_connections", &state.RedisInUse},
		{"bff_redis_pool_max_connections", &state.RedisMax},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return BFFScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return BFFScraped{}, err
	}
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"bff_rate_limit_failures_total", &state.RateLimitFailures},
		{"bff_redis_pool_timeouts_total", &state.PoolTimeouts},
		{"bff_redis_pool_waits_total", &state.RedisWaits},
		{"bff_redis_pool_wait_seconds_total", &state.RedisWaitSeconds},
		{"bff_open_requests_overloaded_total", &state.OpenOverloaded},
	} {
		if *read.into, err = counter(families, read.name); err != nil {
			return BFFScraped{}, err
		}
	}
	if state.KeycloakWaits, err = histogramOf(families, "bff_keycloak_connection_wait_seconds"); err != nil {
		return BFFScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}
