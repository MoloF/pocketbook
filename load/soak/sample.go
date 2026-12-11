package main

import (
	"context"
	"fmt"
	"io"
	"net/http"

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
	RSSBytes   float64
	Goroutines float64
	// Violations is ledger_invariant_violations.
	Violations float64
	// LastReconcile is ledger_reconcile_last_success_timestamp_seconds:
	// Unix time, and zero when no check of the ledger has succeeded yet.
	LastReconcile float64
	// Pools are the pools of connections of the service by their name, the
	// label pool: the requests and the background.
	Pools map[string]poolUse
	// WatchdogStalls is watchdog_stalls_total of the service, summed over
	// its loops: the pieces of work that outlived their deadline.
	WatchdogStalls float64
	// OutboxPending and OutboxAge are outbox_pending_rows and
	// outbox_oldest_age_seconds of the relay of the service.
	OutboxPending float64
	OutboxAge     float64
	// ConsumerLag is kafka_consumer_lag summed over the partitions: how far
	// the consumer of player.events is behind its topic.
	ConsumerLag float64
	// ProjectionLag is projection_lag_seconds of the copy of the line.
	ProjectionLag float64
}

// poolUse is one pool of connections of the service in a sample: its
// connections in use and its size.
type poolUse struct {
	Acquired float64 `json:"acquired"`
	Max      float64 `json:"max"`
}

// servicePools are the names of the pools of the service in the label pool
// of its metrics; every sample has to have both.
var servicePools = []string{"requests", "worker"}

// watchdogStallsMetric is the counter a watchdog of package obs keeps, in
// the service and in the harness alike.
const watchdogStallsMetric = "watchdog_stalls_total"

// scrape reads the state of the service from its /metrics.
func scrape(ctx context.Context, client *http.Client, metricsURL string) (scraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return scraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseMetrics(response.Body)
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
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(body)
	if err != nil {
		return scraped{}, fmt.Errorf("parse /metrics: %w", err)
	}

	var state scraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"process_resident_memory_bytes", &state.RSSBytes},
		{"go_goroutines", &state.Goroutines},
		{"ledger_invariant_violations", &state.Violations},
		{"ledger_reconcile_last_success_timestamp_seconds", &state.LastReconcile},
		{"outbox_pending_rows", &state.OutboxPending},
		{"outbox_oldest_age_seconds", &state.OutboxAge},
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
	state.ConsumerLag = sum(families["kafka_consumer_lag"])
	return state, nil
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
