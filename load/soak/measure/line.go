package measure

import (
	"context"
	"io"
	"net/http"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// LineProcess is line-service, as the report and the checks per process name
// it.
const LineProcess = "line-service"

// LineScraped is what one reading of the /metrics of line-service says.
type LineScraped struct {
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
	// Selections is line_selections: what the line holds in memory.
	Selections float64
	// WatchdogStalls is watchdog_stalls_total, summed over the loops.
	WatchdogStalls float64
	// ConsumerLag is kafka_consumer_lag summed over the partitions: how far
	// the consumer of the feed is behind its topics.
	ConsumerLag float64
	// CatalogSynced is catalog_synced_timestamp_seconds: the Unix time of
	// the last sync of the catalog in Redis, zero before the first one.
	CatalogSynced float64
	// DeadLetters is dlq_messages_total of the consumer of the feed.
	DeadLetters float64
}

// ScrapeLine reads the state of line-service from its /metrics.
func ScrapeLine(ctx context.Context, client *http.Client, metricsURL string) (LineScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return LineScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseLineMetrics(response.Body)
}

// parseLineMetrics takes what the harness follows of line-service out of a
// response in the Prometheus text format. Every gauge must be there, as with
// the service: one that is gone would otherwise pass its budget.
func parseLineMetrics(body io.Reader) (LineScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return LineScraped{}, err
	}
	var state LineScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"line_selections", &state.Selections},
		{"catalog_synced_timestamp_seconds", &state.CatalogSynced},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return LineScraped{}, err
		}
	}
	if state.RuntimeReserveBytes, err = runtimeReserve(families); err != nil {
		return LineScraped{}, err
	}
	// A loop has a stall count from its first piece of work on, and the
	// consumer lag a series for every partition it holds: what is there
	// is added up, and nothing there is no stall and no lag.
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	state.ConsumerLag = sum(families["kafka_consumer_lag"])
	state.DeadLetters = sum(families[deadLettersMetric])
	return state, nil
}
