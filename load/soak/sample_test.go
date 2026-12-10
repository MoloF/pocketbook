package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// processMetricsText is what the service says of its process, and one of
// its counters, which the harness does not read.
const processMetricsText = `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 61
# HELP http_requests_total HTTP requests served, by route and response status.
# TYPE http_requests_total counter
http_requests_total{route="GET /healthz",status="200"} 30001
# HELP process_resident_memory_bytes Resident memory size in bytes.
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.9360128e+07
`

// ledgerMetricsFormat is what the service says of its ledger and its pool;
// the two verbs are the number of violations and the Unix time of the last
// successful check.
const ledgerMetricsFormat = `# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections 1
# TYPE db_pool_max_connections gauge
db_pool_max_connections 10
# TYPE ledger_invariant_violations gauge
ledger_invariant_violations %d
# TYPE ledger_reconcile_last_success_timestamp_seconds gauge
ledger_reconcile_last_success_timestamp_seconds %v
`

// metricsText is a whole /metrics of a service that is well.
var metricsText = processMetricsText + fmt.Sprintf(ledgerMetricsFormat, 0, 1.7965e+09)

// without returns metricsText with the lines of one metric taken out.
func without(metric string) string {
	var kept []string
	for line := range strings.Lines(metricsText) {
		if !strings.Contains(line, metric) {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

func TestParseMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    scraped
		wantErr bool
	}{
		{
			name: "every gauge",
			text: metricsText,
			want: scraped{
				RSSBytes: 28 * bytesInMiB, Goroutines: 61,
				Violations: 0, LastReconcile: 1.7965e+09,
				PoolAcquired: 1, PoolMax: 10,
			},
		},
		{
			name: "violations and a service that never checked its ledger",
			text: processMetricsText + fmt.Sprintf(ledgerMetricsFormat, 3, 0),
			want: scraped{
				RSSBytes: 28 * bytesInMiB, Goroutines: 61,
				Violations: 3, LastReconcile: 0,
				PoolAcquired: 1, PoolMax: 10,
			},
		},
		{
			// A watchdog counts the stalls of every loop apart, and a loop
			// has no count before its first piece of work: what is there is
			// added up, and nothing there is no stall.
			name: "stalls of the watchdog of the service, its loops together",
			text: metricsText + "# TYPE watchdog_stalls_total counter\n" +
				"watchdog_stalls_total{loop=\"ledger-reconcile\"} 2\n" +
				"watchdog_stalls_total{loop=\"outbox-relay\"} 1\n",
			want: scraped{
				RSSBytes: 28 * bytesInMiB, Goroutines: 61,
				Violations: 0, LastReconcile: 1.7965e+09,
				PoolAcquired: 1, PoolMax: 10,
				WatchdogStalls: 3,
			},
		},
		{name: "no resident memory", text: without("process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: without("go_goroutines"), wantErr: true},
		{name: "no violations", text: without("ledger_invariant_violations"), wantErr: true},
		{name: "no time of the last ledger check", text: without("ledger_reconcile_last_success_timestamp_seconds"), wantErr: true},
		{name: "no connections in use", text: without("db_pool_acquired_connections"), wantErr: true},
		{name: "no size of the pool", text: without("db_pool_max_connections"), wantErr: true},
		{
			name:    "a counter under the name of the gauge",
			text:    strings.Replace(metricsText, "# TYPE go_goroutines gauge", "# TYPE go_goroutines counter", 1),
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
			got, err := parseMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("parseMetrics = %+v, want %+v", got, tt.want)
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

	state, err := scrape(ctx, client, server.URL+"/metrics")
	if err != nil || state.RSSBytes != 28*bytesInMiB || state.Goroutines != 61 || state.PoolMax != 10 {
		t.Errorf("scrape of /metrics = %+v, %v; want 28 MiB, 61 goroutines, a pool of 10 and no error", state, err)
	}
	if err := answers(ctx, client, server.URL+"/metrics"); err != nil {
		t.Errorf("answers = %v for a 200, want nil", err)
	}
	if err := answers(ctx, client, server.URL+"/busy"); err == nil {
		t.Error("answers = nil for a 503, want an error")
	}

	start := time.Now()
	if _, err := scrape(ctx, client, server.URL+"/hang"); err == nil {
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
