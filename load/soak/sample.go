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
	// PoolAcquired and PoolMax are the connections of the pool in use and
	// the size of the pool.
	PoolAcquired float64
	PoolMax      float64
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
		{"db_pool_acquired_connections", &state.PoolAcquired},
		{"db_pool_max_connections", &state.PoolMax},
	} {
		*read.into, err = gauge(families, read.name)
		if err != nil {
			return scraped{}, err
		}
	}
	return state, nil
}

func gauge(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
		return 0, fmt.Errorf("/metrics has no gauge %s", name)
	}
	return family.GetMetric()[0].GetGauge().GetValue(), nil
}
