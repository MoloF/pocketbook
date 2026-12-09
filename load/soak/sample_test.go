package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const metricsText = `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 61
# HELP http_requests_total HTTP requests served, by route and response status.
# TYPE http_requests_total counter
http_requests_total{route="GET /healthz",status="200"} 30001
# HELP process_resident_memory_bytes Resident memory size in bytes.
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.9360128e+07
`

func TestParseMetrics(t *testing.T) {
	tests := []struct {
		name           string
		text           string
		wantRSS        float64
		wantGoroutines float64
		wantErr        bool
	}{
		{
			name:           "both gauges",
			text:           metricsText,
			wantRSS:        28 * bytesInMiB,
			wantGoroutines: 61,
		},
		{
			name:    "no resident memory",
			text:    "# TYPE go_goroutines gauge\ngo_goroutines 61\n",
			wantErr: true,
		},
		{
			name:    "no goroutines",
			text:    "# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes 1\n",
			wantErr: true,
		},
		{
			name:    "a counter under the name of the gauge",
			text:    "# TYPE go_goroutines counter\ngo_goroutines 61\n# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes 1\n",
			wantErr: true,
		},
		{
			name:    "not the Prometheus text format",
			text:    "<html>busy</html>",
			wantErr: true,
		},
		{
			name:    "empty response",
			text:    "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rss, goroutines, err := parseMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && (rss != tt.wantRSS || goroutines != tt.wantGoroutines) {
				t.Errorf("parseMetrics = %v bytes, %v goroutines; want %v and %v", rss, goroutines, tt.wantRSS, tt.wantGoroutines)
			}
		})
	}
}

// A service that does not answer must cost the harness its timeout and no
// more: the harness itself must not hang on what it measures.
func TestScrapeGivesUpOnAServiceThatHangs(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			_, _ = w.Write([]byte(metricsText))
		case "/busy":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/hang":
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}))
	defer server.Close()
	defer close(release)

	const timeout = 200 * time.Millisecond
	client := &http.Client{Transport: &http.Transport{}, Timeout: timeout}
	defer client.CloseIdleConnections()
	ctx := context.Background()

	rss, goroutines, err := scrape(ctx, client, server.URL+"/metrics")
	if err != nil || rss != 28*bytesInMiB || goroutines != 61 {
		t.Errorf("scrape of /metrics = %v, %v, %v; want 28 MiB, 61 and no error", rss, goroutines, err)
	}
	if err := answers(ctx, client, server.URL+"/metrics"); err != nil {
		t.Errorf("answers = %v for a 200, want nil", err)
	}
	if err := answers(ctx, client, server.URL+"/busy"); err == nil {
		t.Error("answers = nil for a 503, want an error")
	}

	start := time.Now()
	if _, _, err := scrape(ctx, client, server.URL+"/hang"); err == nil {
		t.Error("scrape of a request that is never answered succeeded, want an error")
	}
	if elapsed := time.Since(start); elapsed > 10*timeout {
		t.Errorf("scrape gave up after %s, want about the timeout of %s", elapsed, timeout)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := answers(cancelled, client, server.URL+"/metrics"); err == nil {
		t.Error("answers = nil with a cancelled context, want an error")
	}
}
