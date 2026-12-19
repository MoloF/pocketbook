package measure

import (
	"context"
	"io"
	"net/http"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// FeedProcess is feed-simulator, as the report and the checks per process
// name it.
const FeedProcess = "feed-simulator"

// FeedScraped is what one reading of the /metrics of feed-simulator says.
type FeedScraped struct {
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
	WatchdogStalls      float64
}

// ScrapeFeed reads the state of feed-simulator from its /metrics.
func ScrapeFeed(ctx context.Context, client *http.Client, metricsURL string) (FeedScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return FeedScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseFeedMetrics(response.Body)
}

// parseFeedMetrics takes what the harness follows of feed-simulator out of a
// response in the Prometheus text format: its process and the stalls of its
// watchdog.
func parseFeedMetrics(body io.Reader) (FeedScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return FeedScraped{}, err
	}
	var state FeedScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return FeedScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return FeedScraped{}, err
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}
