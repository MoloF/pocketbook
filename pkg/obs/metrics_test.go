package obs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestMetricsHandler(t *testing.T) {
	// Requests served before the scrape: each row is one series of the
	// request counter.
	served := []struct {
		route  string
		status int
		times  int
	}{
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

	response := httptest.NewRecorder()
	scrape := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
	telemetry.MetricsHandler().ServeHTTP(response, scrape)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.Code)
	}
	if contentType := response.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain") {
		t.Errorf("Content-Type = %q, want the Prometheus text format", contentType)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(response.Body)
	if err != nil {
		t.Fatalf("response is not in the Prometheus text format: %v", err)
	}

	t.Run("runtime and process collectors", func(t *testing.T) {
		// The soak run reads these two from /metrics.
		for _, name := range []string{"go_goroutines", "process_resident_memory_bytes"} {
			if families[name] == nil {
				t.Errorf("metric %s is missing", name)
			}
		}
	})

	t.Run("request counter by route and status", func(t *testing.T) {
		for _, s := range served {
			labels := map[string]string{"route": s.route, "status": strconv.Itoa(s.status)}
			metric := findMetric(families["http_requests_total"], labels)
			if metric == nil {
				t.Errorf("http_requests_total%v is missing", labels)
				continue
			}
			if got := metric.GetCounter().GetValue(); got != float64(s.times) {
				t.Errorf("http_requests_total%v = %v, want %d", labels, got, s.times)
			}
		}
	})

	t.Run("duration histogram by route", func(t *testing.T) {
		wantCount := map[string]uint64{}
		for _, s := range served {
			wantCount[s.route] += uint64(s.times)
		}
		for route, want := range wantCount {
			labels := map[string]string{"route": route}
			metric := findMetric(families["http_request_duration_seconds"], labels)
			if metric == nil {
				t.Errorf("http_request_duration_seconds%v is missing", labels)
				continue
			}
			if got := metric.GetHistogram().GetSampleCount(); got != want {
				t.Errorf("http_request_duration_seconds%v counted %d requests, want %d", labels, got, want)
			}
		}
	})

	t.Run("no identifier labels", func(t *testing.T) {
		// A label value per player or per bet would create a series for each.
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
	})
}

// findMetric returns the metric of family whose labels are exactly want, or
// nil.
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
