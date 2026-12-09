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

// scrape reads the resident memory and the number of goroutines of the
// service from its /metrics.
func scrape(ctx context.Context, client *http.Client, metricsURL string) (rssBytes, goroutines float64, err error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return 0, 0, err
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

// parseMetrics takes the two gauges the harness follows out of a response in
// the Prometheus text format.
func parseMetrics(body io.Reader) (rssBytes, goroutines float64, err error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(body)
	if err != nil {
		return 0, 0, fmt.Errorf("parse /metrics: %w", err)
	}
	rssBytes, err = gauge(families, "process_resident_memory_bytes")
	if err != nil {
		return 0, 0, err
	}
	goroutines, err = gauge(families, "go_goroutines")
	if err != nil {
		return 0, 0, err
	}
	return rssBytes, goroutines, nil
}

func gauge(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
		return 0, fmt.Errorf("/metrics has no gauge %s", name)
	}
	return family.GetMetric()[0].GetGauge().GetValue(), nil
}
