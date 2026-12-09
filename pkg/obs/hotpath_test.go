package obs

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/goleak"
)

// The Collector is never on the path of a request: one that is down, or that
// accepts an export and never answers, costs the spans it does not get and
// nothing else. More requests are served here than the span queue holds, so
// the queue overflows on the way. A request that waited for an export, or for
// room in the queue, would wait for the exporter's 10 s.
func TestRequestsDoNotWaitForTheCollector(t *testing.T) {
	const (
		// The queue of the batch processor holds 2048 spans.
		requests = 5000
		// Far above what the requests take on a loaded machine, far below
		// one export timeout.
		limit = 5 * time.Second
		// Time the telemetry gets to stop.
		stopDeadline = 300 * time.Millisecond
		slack        = 3 * time.Second
	)

	tests := []struct {
		name     string
		endpoint func(t *testing.T) string
		// wantStopErr: what is left in the queue cannot be exported in time.
		wantStopErr error
	}{
		{
			name:     "collector down",
			endpoint: func(t *testing.T) string { return "http://" + closedAddr(t) + "/v1/traces" },
		},
		{
			name:        "collector never answers",
			endpoint:    hungCollector,
			wantStopErr: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := tt.endpoint(t)
			// Whatever runs from here on belongs to the telemetry or to the
			// Collector's side of its connections, and must be gone after
			// the stop.
			startedBefore := goleak.IgnoreCurrent()

			exporter, err := newExporter(context.Background(), endpoint)
			if err != nil {
				t.Fatalf("newExporter: %v", err)
			}
			provider := newTracerProvider(exporter, "obs-test")
			telemetry := newTelemetry(newLogger(io.Discard), newMetrics(), provider)
			handler := telemetry.Middleware("GET /", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)

			start := time.Now()
			served := 0
			for served < requests && time.Since(start) <= limit {
				handler.ServeHTTP(httptest.NewRecorder(), request)
				served++
			}
			if served < requests {
				t.Errorf("%d of %d requests took %s, want them not to wait for the Collector", served, requests, time.Since(start))
			}

			// The metrics count every request, whatever happens to its span.
			counted := telemetry.metrics.requests.WithLabelValues("GET /", strconv.Itoa(http.StatusOK))
			if got := testutil.ToFloat64(counted); got != float64(served) {
				t.Errorf("http_requests_total = %v, want %d", got, served)
			}

			ctx, cancel := context.WithTimeout(context.Background(), stopDeadline)
			defer cancel()
			stopping := time.Now()
			err = stopTraces(ctx, provider, exporter)
			if !errors.Is(err, tt.wantStopErr) {
				t.Errorf("stop = %v, want %v", err, tt.wantStopErr)
			}
			if elapsed := time.Since(stopping); elapsed > stopDeadline+slack {
				t.Errorf("stop took %s with a full queue, want it to hold its %s deadline", elapsed, stopDeadline)
			}
			goleak.VerifyNone(t, startedBefore)
		})
	}
}

// hungCollector starts a Collector that accepts an export and never answers
// it, and returns its endpoint.
func hungCollector(t *testing.T) string {
	t.Helper()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// The server notices a dropped connection only after the request
		// body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	return server.URL + "/v1/traces"
}
