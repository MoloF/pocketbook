package obs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"go.opentelemetry.io/otel/trace/noop"
)

// routeTraffic is how many requests a route answered with a status before
// the scrape: one series of the request counter.
type routeTraffic struct {
	route  string
	status int
	times  int
}

func TestMetricsHandler(t *testing.T) {
	served := []routeTraffic{
		{route: "GET /healthz", status: http.StatusOK, times: 3},
		{route: "GET /things", status: http.StatusOK, times: 1},
		{route: "GET /things", status: http.StatusInternalServerError, times: 2},
	}

	telemetry := newTelemetry(newLogger(io.Discard), newMetrics(), noop.NewTracerProvider())
	for _, s := range served {
		handler := telemetry.Middleware(s.route, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(s.status)
		}))
		for range s.times {
			request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
			handler.ServeHTTP(httptest.NewRecorder(), request)
		}
	}

	response := scrape(telemetry)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.Code)
	}
	if contentType := response.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain") {
		t.Errorf("Content-Type = %q, want the Prometheus text format", contentType)
	}
	families := parseMetrics(t, response)

	t.Run("runtime and process collectors", func(t *testing.T) {
		// The soak run reads these two from /metrics.
		for _, name := range []string{"go_goroutines", "process_resident_memory_bytes"} {
			if families[name] == nil {
				t.Errorf("metric %s is missing", name)
			}
		}
	})
	t.Run("request counter by route and status", func(t *testing.T) {
		checkRequestCounter(t, families["http_requests_total"], served)
	})
	t.Run("duration histogram by route", func(t *testing.T) {
		checkDurationHistogram(t, families["http_request_duration_seconds"], served)
	})
	t.Run("no identifier labels", func(t *testing.T) {
		checkNoIdentifierLabels(t, families)
	})
}

func checkRequestCounter(t *testing.T, family *dto.MetricFamily, served []routeTraffic) {
	t.Helper()
	for _, s := range served {
		labels := map[string]string{"route": s.route, "status": strconv.Itoa(s.status)}
		metric := findMetric(family, labels)
		if metric == nil {
			t.Errorf("http_requests_total%v is missing", labels)
			continue
		}
		if got := metric.GetCounter().GetValue(); got != float64(s.times) {
			t.Errorf("http_requests_total%v = %v, want %d", labels, got, s.times)
		}
	}
}

func checkDurationHistogram(t *testing.T, family *dto.MetricFamily, served []routeTraffic) {
	t.Helper()
	wantCount := map[string]uint64{}
	for _, s := range served {
		wantCount[s.route] += uint64(s.times)
	}
	for route, want := range wantCount {
		labels := map[string]string{"route": route}
		metric := findMetric(family, labels)
		if metric == nil {
			t.Errorf("http_request_duration_seconds%v is missing", labels)
			continue
		}
		if got := metric.GetHistogram().GetSampleCount(); got != want {
			t.Errorf("http_request_duration_seconds%v counted %d requests, want %d", labels, got, want)
		}
	}
}

// checkNoIdentifierLabels fails on a player_id or bet_id label: a label value
// per player or bet would create a series for each.
func checkNoIdentifierLabels(t *testing.T, families map[string]*dto.MetricFamily) {
	t.Helper()
	forbidden := map[string]bool{"player_id": true, "bet_id": true}
	for name, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if forbidden[label.GetName()] {
					t.Errorf("metric %s has the label %s", name, label.GetName())
				}
			}
		}
	}
}

// A metric a service registers is served next to the package's own, and a
// second metric of the same name is an error the service sees at start, not
// a silent replacement.
func TestRegister(t *testing.T) {
	telemetry := newTelemetry(newLogger(io.Discard), newMetrics(), noop.NewTracerProvider())
	newGauge := func() prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: "ledger_invariant_violations", Help: "Test."})
	}

	violations := newGauge()
	if err := telemetry.Register(violations); err != nil {
		t.Fatalf("Register: %v", err)
	}
	violations.Set(3)

	families := parseMetrics(t, scrape(telemetry))
	metric := findMetric(families["ledger_invariant_violations"], map[string]string{})
	if metric == nil {
		t.Fatal("the registered metric is not served")
	}
	if got := metric.GetGauge().GetValue(); got != 3 {
		t.Errorf("ledger_invariant_violations = %v, want 3", got)
	}
	if families["go_goroutines"] == nil {
		t.Error("the metrics of the package are gone after Register")
	}

	tests := []struct {
		name      string
		collector prometheus.Collector
	}{
		{name: "the same metric again", collector: violations},
		{name: "another metric of the same name", collector: newGauge()},
		{name: "a name the package has taken", collector: prometheus.NewCounterVec(
			prometheus.CounterOpts{Name: "http_requests_total", Help: "Test."}, []string{"route", "status"})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := telemetry.Register(tt.collector); err == nil {
				t.Error("Register accepted the metric, want an error")
			}
		})
	}
}

// scrape serves one /metrics request without Accept-Encoding.
func scrape(telemetry *Telemetry) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
	telemetry.MetricsHandler().ServeHTTP(response, request)
	return response
}

func parseMetrics(t *testing.T, response *httptest.ResponseRecorder) map[string]*dto.MetricFamily {
	t.Helper()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(response.Body)
	if err != nil {
		t.Fatalf("response is not in the Prometheus text format: %v", err)
	}
	return families
}

// findMetric returns family's metric whose labels are exactly want, or nil.
func findMetric(family *dto.MetricFamily, want map[string]string) *dto.Metric {
	for _, metric := range family.GetMetric() {
		if len(metric.GetLabel()) != len(want) {
			continue
		}
		matches := true
		for _, label := range metric.GetLabel() {
			if want[label.GetName()] != label.GetValue() {
				matches = false
			}
		}
		if matches {
			return metric
		}
	}
	return nil
}

// /metrics answers uncompressed even to a scrape that accepts gzip, so no
// scrape allocates a gzip writer on the service's heap.
func TestMetricsHandler_uncompressed(t *testing.T) {
	telemetry := newTelemetry(newLogger(io.Discard), newMetrics(), noop.NewTracerProvider())
	for _, accept := range []string{"gzip", "gzip, deflate, br", "zstd, gzip", ""} {
		response := httptest.NewRecorder()
		scrape := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
		if accept != "" {
			scrape.Header.Set("Accept-Encoding", accept)
		}
		telemetry.MetricsHandler().ServeHTTP(response, scrape)
		if response.Code != http.StatusOK {
			t.Fatalf("a scrape accepting %q: status %d, want 200", accept, response.Code)
		}
		if encoding := response.Header().Get("Content-Encoding"); encoding != "" {
			t.Fatalf("a scrape accepting %q: Content-Encoding %q, want none", accept, encoding)
		}
		if !strings.Contains(response.Body.String(), "go_goroutines") {
			t.Fatalf("a scrape accepting %q: the body is not the plain text of the metrics", accept)
		}
	}
}
