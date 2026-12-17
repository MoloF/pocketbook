package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// newClient returns the HTTP client of the harness. A request and the
// reading of its response together may take hangAfter and no longer.
func newClient() *http.Client {
	return &http.Client{
		// A transport of its own, so that the idle connections can be
		// closed when the run ends.
		Transport: &http.Transport{},
		Timeout:   hangAfter,
	}
}

// answers returns nil when a GET of url is answered with 200.
func answers(ctx context.Context, client *http.Client, url string) error {
	response, err := get(ctx, client, url)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

// scraped is what one reading of /metrics says about the service.
type scraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	// Violations is ledger_invariant_violations.
	Violations float64
	// LastReconcile is ledger_reconcile_last_success_timestamp_seconds:
	// Unix time, and zero when no check of the ledger has succeeded yet.
	LastReconcile float64
	// Pools are the pools of connections of the service by their name, the
	// label pool: the requests, the background and the settlements.
	Pools map[string]poolUse
	// WatchdogStalls is watchdog_stalls_total of the service, summed over
	// its loops: the pieces of work that outlived their deadline.
	WatchdogStalls float64
	// OutboxPending and OutboxAge are outbox_pending_rows and
	// outbox_oldest_age_seconds of the relay of the service.
	OutboxPending float64
	OutboxAge     float64
	// ConsumerLag is kafka_consumer_lag summed over the partitions: how far
	// the consumer of player.events is behind its topic. SettlementLag is
	// the same of the consumer of settlement.events, which the settlement
	// judges.
	ConsumerLag   float64
	SettlementLag float64
	// ProjectionLag is projection_lag_seconds of the copy of the line.
	ProjectionLag float64
	// LineSelections is line_selections: the selections the copy of the line
	// holds in memory, which the tombstones of line-service keep bounded.
	LineSelections float64
	// DeadLetters is dlq_messages_total of the service by its consumer
	// group: the reader of the line and the consumer of the players.
	DeadLetters map[string]float64
}

// lineScraped is what one reading of the /metrics of line-service says.
type lineScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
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

// feedScraped is what one reading of the /metrics of feed-simulator says.
type feedScraped struct {
	RSSBytes float64
	// FootprintBytes is the physical footprint of the process on macOS, read
	// apart from /metrics (footprint.go); zero elsewhere.
	FootprintBytes float64
	// HeapInuseBytes is go_memstats_heap_inuse_bytes: the spans of the heap
	// of the Go runtime in use.
	HeapInuseBytes float64
	Goroutines     float64
	WatchdogStalls float64
}

// poolUse is one pool of connections of the service in a sample: its
// connections in use and its size.
type poolUse struct {
	Acquired float64 `json:"acquired"`
	Max      float64 `json:"max"`
	// Waits and WaitSeconds are db_pool_acquire_waits_total and
	// db_pool_acquire_wait_seconds_total: the acquires that found no idle
	// connection, and how long they waited, since the service started.
	Waits       float64 `json:"waits"`
	WaitSeconds float64 `json:"wait_seconds"`
}

// servicePools are the names of the pools of the service in the label pool
// of its metrics; every sample has to have all three.
var servicePools = []string{"requests", workerPool, "settlement"}

// workerPool is the pool of the background of the service: the relay, the
// check of the ledger, the handlers of player.events and the cleanup of the
// keys. Its loops each take a connection, and the pool may be full at an
// instant without a wait: it is judged by its wait, not by its share in use
// (C-0011).
const workerPool = "worker"

// watchdogStallsMetric is the counter a watchdog of package obs keeps, in
// the service and in the harness alike.
const watchdogStallsMetric = "watchdog_stalls_total"

// deadLettersMetric is the counter every consumer keeps of the messages it
// sent to a dead-letter topic, with its consumer group in the label group.
// A series comes with the first such message: none is none sent.
const deadLettersMetric = "dlq_messages_total"

// The consumer groups whose dead letters a run judges: the two readers of
// wallet-service and the consumer of the feed of line-service.
const (
	walletLineGroup    = "wallet-line"
	walletPlayersGroup = "wallet-player"
	lineGroup          = "line"
)

// byGroup adds up the series of a counter by their label group.
func byGroup(family *dto.MetricFamily) map[string]float64 {
	groups := map[string]float64{}
	for _, metric := range family.GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == "group" {
				groups[pair.GetValue()] += metric.GetCounter().GetValue()
			}
		}
	}
	return groups
}

// scrape reads the state of the service from its /metrics.
func scrape(ctx context.Context, client *http.Client, metricsURL string) (scraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return scraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseMetrics(response.Body)
}

// scrapeLine reads the state of line-service from its /metrics.
func scrapeLine(ctx context.Context, client *http.Client, metricsURL string) (lineScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return lineScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseLineMetrics(response.Body)
}

// scrapeFeed reads the state of feed-simulator from its /metrics.
func scrapeFeed(ctx context.Context, client *http.Client, metricsURL string) (feedScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return feedScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseFeedMetrics(response.Body)
}

// get returns the response to a GET of url if its status is 200. The caller
// closes the body.
func get(ctx context.Context, client *http.Client, url string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		return nil, fmt.Errorf("GET %s: status %d", url, response.StatusCode)
	}
	return response, nil
}

// parseMetrics takes the gauges the harness follows out of a response in
// the Prometheus text format. Every one of them must be there: a service
// that stopped publishing a gauge would otherwise pass the budget on it.
func parseMetrics(body io.Reader) (scraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return scraped{}, err
	}

	var state scraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
		{"ledger_invariant_violations", &state.Violations},
		{"ledger_reconcile_last_success_timestamp_seconds", &state.LastReconcile},
		{"outbox_pending_rows", &state.OutboxPending},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
		{"line_selections", &state.LineSelections},
	} {
		*read.into, err = gauge(families, read.name)
		if err != nil {
			return scraped{}, err
		}
	}
	state.Pools = map[string]poolUse{}
	for _, pool := range servicePools {
		var use poolUse
		if use.Acquired, err = labeledGauge(families, "db_pool_acquired_connections", "pool", pool); err != nil {
			return scraped{}, err
		}
		if use.Max, err = labeledGauge(families, "db_pool_max_connections", "pool", pool); err != nil {
			return scraped{}, err
		}
		if use.Waits, err = labeledCounter(families, "db_pool_acquire_waits_total", "pool", pool); err != nil {
			return scraped{}, err
		}
		if use.WaitSeconds, err = labeledCounter(families, "db_pool_acquire_wait_seconds_total", "pool", pool); err != nil {
			return scraped{}, err
		}
		state.Pools[pool] = use
	}
	if state.ProjectionLag, err = labeledGauge(families, "projection_lag_seconds", "projection", "line"); err != nil {
		return scraped{}, err
	}
	// A loop has its count of stalls from its first piece of work on: a
	// service that has not checked its ledger yet has no series, and no
	// stall. The lag of a consumer has a series for every partition it
	// holds, and none before it holds one.
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	lags := lagByGroup(families["kafka_consumer_lag"])
	state.SettlementLag = lags[walletSettlementGroup]
	delete(lags, walletSettlementGroup)
	for _, lag := range lags {
		state.ConsumerLag += lag
	}
	state.DeadLetters = byGroup(families[deadLettersMetric])
	return state, nil
}

// parseLineMetrics takes what the harness follows of line-service out of a
// response in the Prometheus text format. Every gauge must be there, as with
// the service: one that is gone would otherwise pass its budget.
func parseLineMetrics(body io.Reader) (lineScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return lineScraped{}, err
	}
	var state lineScraped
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
			return lineScraped{}, err
		}
	}
	// A loop has its count of stalls from its first piece of work on, and
	// the lag of the consumer a series for every partition it holds: what is
	// there is added up, and nothing there is no stall and no lag.
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	state.ConsumerLag = sum(families["kafka_consumer_lag"])
	state.DeadLetters = sum(families[deadLettersMetric])
	return state, nil
}

// parseFeedMetrics does the same for feed-simulator: its process and the
// stalls of its watchdog.
func parseFeedMetrics(body io.Reader) (feedScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return feedScraped{}, err
	}
	var state feedScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_memstats_heap_inuse_bytes", &state.HeapInuseBytes},
		{"go_goroutines", &state.Goroutines},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return feedScraped{}, err
		}
	}
	state.WatchdogStalls = sum(families[watchdogStallsMetric])
	return state, nil
}

func metricFamilies(body io.Reader) (map[string]*dto.MetricFamily, error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(body)
	if err != nil {
		return nil, fmt.Errorf("parse /metrics: %w", err)
	}
	return families, nil
}

// histogramBucket is a bucket of a cumulative histogram: how many
// observations were at most UpperBound seconds.
type histogramBucket struct {
	UpperBound float64 `json:"-"`
	Count      float64 `json:"count"`
}

// MarshalJSON writes the bound of +Inf as a string, which JSON can hold.
func (b histogramBucket) MarshalJSON() ([]byte, error) {
	bound := strconv.FormatFloat(b.UpperBound, 'g', -1, 64)
	return json.Marshal(struct {
		Le    string  `json:"le"`
		Count float64 `json:"count"`
	}{bound, b.Count})
}

// histogramOf reads the one series of a histogram, its +Inf bucket last.
func histogramOf(families map[string]*dto.MetricFamily, name string) ([]histogramBucket, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetHistogram() == nil {
		return nil, fmt.Errorf("/metrics has no histogram %s", name)
	}
	histogram := family.GetMetric()[0].GetHistogram()
	buckets := make([]histogramBucket, 0, len(histogram.GetBucket())+1)
	for _, bucket := range histogram.GetBucket() {
		buckets = append(buckets, histogramBucket{UpperBound: bucket.GetUpperBound(), Count: float64(bucket.GetCumulativeCount())})
	}
	if n := len(buckets); n == 0 || !math.IsInf(buckets[n-1].UpperBound, 1) {
		buckets = append(buckets, histogramBucket{UpperBound: math.Inf(1), Count: float64(histogram.GetSampleCount())})
	}
	return buckets, nil
}

// boundsMs takes the p99 and the worst of what a histogram gained between
// two readings, in ms: each is the bound of the first bucket that holds
// that share, so at most that. Beyond the last finite bound reads beyondMs.
func boundsMs(first, last []histogramBucket, beyondMs float64) (p99Ms, worstMs float64) {
	if len(first) != len(last) || len(last) == 0 {
		return 0, 0
	}
	total := last[len(last)-1].Count - first[len(first)-1].Count
	if total <= 0 {
		return 0, 0
	}
	boundMs := func(i int) float64 {
		if math.IsInf(last[i].UpperBound, 1) {
			return beyondMs
		}
		return last[i].UpperBound * 1000
	}
	p99Ms, worstMs = -1, -1
	for i := range last {
		held := last[i].Count - first[i].Count
		if p99Ms < 0 && held >= 0.99*total {
			p99Ms = boundMs(i)
		}
		if worstMs < 0 && held >= total {
			worstMs = boundMs(i)
		}
	}
	return p99Ms, worstMs
}

// sum adds up the series of a gauge or of a counter; a metric that has none
// adds up to zero.
func sum(family *dto.MetricFamily) float64 {
	total := 0.0
	for _, metric := range family.GetMetric() {
		total += metric.GetGauge().GetValue() + metric.GetCounter().GetValue()
	}
	return total
}

func gauge(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
		return 0, fmt.Errorf("/metrics has no gauge %s", name)
	}
	return family.GetMetric()[0].GetGauge().GetValue(), nil
}

// labeledCounter returns the value of the one series of a counter whose
// label has the given value.
func labeledCounter(families map[string]*dto.MetricFamily, name, label, value string) (float64, error) {
	for _, metric := range families[name].GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && metric.GetCounter() != nil {
				return metric.GetCounter().GetValue(), nil
			}
		}
	}
	return 0, fmt.Errorf("/metrics has no counter %s{%s=%q}", name, label, value)
}

// labeledGauge returns the value of the one series of a gauge whose label
// has the given value.
func labeledGauge(families map[string]*dto.MetricFamily, name, label, value string) (float64, error) {
	for _, metric := range families[name].GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && metric.GetGauge() != nil {
				return metric.GetGauge().GetValue(), nil
			}
		}
	}
	return 0, fmt.Errorf("/metrics has no gauge %s{%s=%q}", name, label, value)
}
