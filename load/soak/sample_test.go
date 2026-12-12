package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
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
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
`

// ledgerMetricsFormat is what the service says of its ledger, its pools,
// its outbox and its copy of the line; the three verbs are the number of
// violations, the Unix time of the last successful check and the selections
// its copy of the line holds.
const ledgerMetricsFormat = `# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections{pool="requests"} 1
db_pool_acquired_connections{pool="worker"} 2
db_pool_acquired_connections{pool="settlement"} 3
# TYPE db_pool_max_connections gauge
db_pool_max_connections{pool="requests"} 10
db_pool_max_connections{pool="worker"} 4
db_pool_max_connections{pool="settlement"} 4
# TYPE db_pool_acquire_waits_total counter
db_pool_acquire_waits_total{pool="requests"} 2
db_pool_acquire_waits_total{pool="worker"} 7
db_pool_acquire_waits_total{pool="settlement"} 2
# TYPE db_pool_acquire_wait_seconds_total counter
db_pool_acquire_wait_seconds_total{pool="requests"} 0.004
db_pool_acquire_wait_seconds_total{pool="worker"} 0.25
db_pool_acquire_wait_seconds_total{pool="settlement"} 0.003
# TYPE ledger_invariant_violations gauge
ledger_invariant_violations %d
# TYPE ledger_reconcile_last_success_timestamp_seconds gauge
ledger_reconcile_last_success_timestamp_seconds %v
# TYPE outbox_pending_rows gauge
outbox_pending_rows 3
# TYPE outbox_oldest_age_seconds gauge
outbox_oldest_age_seconds 0.25
# TYPE projection_lag_seconds gauge
projection_lag_seconds{projection="line"} 0.5
# TYPE line_selections gauge
line_selections %d
`

// metricsText is a whole /metrics of a service that is well.
var metricsText = processMetricsText + fmt.Sprintf(ledgerMetricsFormat, 0, 1.7965e+09, 480)

// wellPools are the pools of metricsText.
var wellPools = map[string]poolUse{
	"requests":   {Acquired: 1, Max: 10, Waits: 2, WaitSeconds: 0.004},
	"worker":     {Acquired: 2, Max: 4, Waits: 7, WaitSeconds: 0.25},
	"settlement": {Acquired: 3, Max: 4, Waits: 2, WaitSeconds: 0.003},
}

// well is what metricsText says, the numbers of the test changed by change.
func well(change func(*scraped)) scraped {
	state := scraped{
		RSSBytes: 28 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 61,
		Violations: 0, LastReconcile: 1.7965e+09,
		Pools:         wellPools,
		OutboxPending: 3, OutboxAge: 0.25, ProjectionLag: 0.5,
		LineSelections: 480,
		DeadLetters:    map[string]float64{},
	}
	change(&state)
	return state
}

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
		{name: "every gauge", text: metricsText, want: well(func(*scraped) {})},
		{
			name: "violations and a service that never checked its ledger",
			text: processMetricsText + fmt.Sprintf(ledgerMetricsFormat, 3, 0, 480),
			want: well(func(s *scraped) { s.Violations, s.LastReconcile = 3, 0 }),
		},
		{
			// A watchdog counts the stalls of every loop apart, and a loop
			// has no count before its first piece of work: what is there is
			// added up, and nothing there is no stall. The same for the lag
			// of the consumer, a series a partition.
			name: "stalls of the watchdog and the lag of the consumer, added up",
			text: metricsText + "# TYPE watchdog_stalls_total counter\n" +
				"watchdog_stalls_total{loop=\"ledger-reconcile\"} 2\n" +
				"watchdog_stalls_total{loop=\"outbox-relay\"} 1\n" +
				"# TYPE kafka_consumer_lag gauge\n" +
				"kafka_consumer_lag{group=\"wallet-player\",partition=\"0\",topic=\"player.events\"} 4\n" +
				"kafka_consumer_lag{group=\"wallet-player\",partition=\"1\",topic=\"player.events\"} 5\n",
			want: well(func(s *scraped) { s.WatchdogStalls, s.ConsumerLag = 3, 9 }),
		},
		{
			// A series comes with the first dead letter of a group, and the
			// groups are kept apart: the run names the one that sent it.
			name: "dead letters by consumer group",
			text: metricsText + "# TYPE dlq_messages_total counter\n" +
				"dlq_messages_total{group=\"wallet-line\",topic=\"line.odds\"} 2\n" +
				"dlq_messages_total{group=\"wallet-player\",topic=\"player.events\"} 1\n",
			want: well(func(s *scraped) { s.DeadLetters = map[string]float64{walletLineGroup: 2, walletPlayersGroup: 1} }),
		},
		{name: "no resident memory", text: without("process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: without("go_goroutines"), wantErr: true},
		{name: "no violations", text: without("ledger_invariant_violations"), wantErr: true},
		{name: "no time of the last ledger check", text: without("ledger_reconcile_last_success_timestamp_seconds"), wantErr: true},
		{name: "no connections in use", text: without("db_pool_acquired_connections"), wantErr: true},
		{name: "no size of the pools", text: without("db_pool_max_connections"), wantErr: true},
		// The wait of a pool is what judges the background (C-0011): a
		// service that stopped serving it would pass on nothing.
		{name: "no waits of the pools", text: without("db_pool_acquire_waits_total"), wantErr: true},
		{name: "no time the pools waited", text: without("db_pool_acquire_wait_seconds_total"), wantErr: true},
		{name: "no pool of the background", text: without(`pool="worker"`), wantErr: true},
		{name: "no outbox", text: without("outbox_oldest_age_seconds"), wantErr: true},
		{name: "no lag of the line", text: without("projection_lag_seconds"), wantErr: true},
		{name: "no selections of the line", text: without("line_selections"), wantErr: true},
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
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseMetrics = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// lineMetricsFormat is what line-service says of itself: its process, its
// line, the sync of its catalog, the lag of its consumer of the feed and the
// stalls of its watchdog. The two verbs are the selections its line holds
// and the Unix time of the last sync of the catalog.
const lineMetricsFormat = `# TYPE go_goroutines gauge
go_goroutines 44
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 4.194304e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE line_selections gauge
line_selections %d
# TYPE line_stale_updates_total counter
line_stale_updates_total 1200
# TYPE catalog_synced_timestamp_seconds gauge
catalog_synced_timestamp_seconds %v
# TYPE kafka_consumer_lag gauge
kafka_consumer_lag{group="line",partition="0",topic="feed.odds"} 3
kafka_consumer_lag{group="line",partition="1",topic="feed.odds"} 4
kafka_consumer_lag{group="line",partition="0",topic="feed.results"} 0
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="catalog-sync"} 1
watchdog_stalls_total{loop="line-pass"} 2
`

// lineMetricsText is a whole /metrics of a line-service that is well: a line
// of 500 selections and a catalog synced a moment ago.
var lineMetricsText = fmt.Sprintf(lineMetricsFormat, 500, 1.7965e+09)

// feedMetricsText is a whole /metrics of a feed-simulator that is well.
const feedMetricsText = `# TYPE go_goroutines gauge
go_goroutines 21
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.097152e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE feed_published_total counter
feed_published_total{topic="feed.odds"} 30000
feed_published_total{topic="feed.results"} 120
`

// withoutIn returns text with the lines of one metric taken out.
func withoutIn(text, metric string) string {
	var kept []string
	for line := range strings.Lines(text) {
		if !strings.Contains(line, metric) {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "")
}

// The harness reads of line-service what its budgets are written in: the
// process, the line it holds, the sync of the catalog, the lag of its
// consumer and the stalls of its watchdog. A gauge that is gone is an error,
// as with the service.
func TestParseLineMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    lineScraped
		wantErr bool
	}{
		{
			name: "every gauge",
			text: lineMetricsText,
			want: lineScraped{
				RSSBytes: 40 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 44, Selections: 500,
				WatchdogStalls: 3, ConsumerLag: 7, CatalogSynced: 1.7965e+09,
			},
		},
		{
			// Before the first sync there is no watchdog of it either, and
			// the consumer has no series before it holds a partition.
			name: "a catalog that was never synced and a consumer that holds nothing",
			text: strings.Replace(
				withoutIn(withoutIn(lineMetricsText, "kafka_consumer_lag"), "watchdog_stalls_total"),
				"catalog_synced_timestamp_seconds 1.7965e+09", "catalog_synced_timestamp_seconds 0", 1),
			want: lineScraped{RSSBytes: 40 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 44, Selections: 500},
		},
		{
			// The consumer of the feed counts what it sent to the dead-letter
			// topics, a series a topic, from the first one on.
			name: "dead letters of the consumer of the feed, added up",
			text: lineMetricsText + "# TYPE dlq_messages_total counter\n" +
				"dlq_messages_total{group=\"line\",topic=\"feed.odds\"} 2\n" +
				"dlq_messages_total{group=\"line\",topic=\"feed.results\"} 1\n",
			want: lineScraped{
				RSSBytes: 40 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 44, Selections: 500,
				WatchdogStalls: 3, ConsumerLag: 7, CatalogSynced: 1.7965e+09, DeadLetters: 3,
			},
		},
		{name: "no resident memory", text: withoutIn(lineMetricsText, "process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: withoutIn(lineMetricsText, "go_goroutines"), wantErr: true},
		{name: "no selections", text: withoutIn(lineMetricsText, "line_selections"), wantErr: true},
		{name: "no sync of the catalog", text: withoutIn(lineMetricsText, "catalog_synced_timestamp_seconds"), wantErr: true},
		{name: "not the Prometheus text format", text: "<html>busy</html>", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseLineMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseLineMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseLineMetrics = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Of feed-simulator the harness reads its process and the stalls of its
// watchdog.
func TestParseFeedMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    feedScraped
		wantErr bool
	}{
		{
			name: "every gauge, and no stall",
			text: feedMetricsText,
			want: feedScraped{RSSBytes: 20 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 21},
		},
		{
			name: "a stall of its publisher",
			text: feedMetricsText + "# TYPE watchdog_stalls_total counter\n" +
				"watchdog_stalls_total{loop=\"feed-publisher\"} 2\n",
			want: feedScraped{RSSBytes: 20 * bytesInMiB, HeapInuseBytes: 8 * bytesInMiB, Goroutines: 21, WatchdogStalls: 2},
		},
		{name: "no resident memory", text: withoutIn(feedMetricsText, "process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: withoutIn(feedMetricsText, "go_goroutines"), wantErr: true},
		{name: "empty response", text: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFeedMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseFeedMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseFeedMetrics = %+v, want %+v", got, tt.want)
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
	if err != nil || state.RSSBytes != 28*bytesInMiB || state.Goroutines != 61 || state.Pools["requests"].Max != 10 {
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

// A dead letter on /metrics of either service reaches its sample: the
// harness reads the counter of every consumer group of wallet-service, and
// the one of the consumer of the feed of line-service.
func TestDeadLettersReachTheSamples(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const deadLetters = "# TYPE dlq_messages_total counter\n"
		switch r.URL.Path {
		case "/wallet":
			_, _ = io.WriteString(w, metricsText+deadLetters+"dlq_messages_total{group=\"wallet-line\",topic=\"line.odds\"} 1\n")
		case "/line":
			_, _ = io.WriteString(w, lineMetricsText+deadLetters+"dlq_messages_total{group=\"line\",topic=\"feed.odds\"} 2\n")
		}
	}))
	defer server.Close()
	client := newClient()
	defer client.CloseIdleConnections()

	now := time.Now()
	taken, err := takeSample(context.Background(), client, server.URL+"/wallet", "wallet", now, now)
	if err != nil {
		t.Fatal(err)
	}
	if got := taken.DeadLetters[walletLineGroup]; got != 1 {
		t.Errorf("the sample of wallet-service has %v dead letters of %s, want 1", got, walletLineGroup)
	}
	line, err := scrapeLine(context.Background(), client, server.URL+"/line")
	if err != nil {
		t.Fatal(err)
	}
	if line.DeadLetters != 2 {
		t.Errorf("the sample of line-service has %v dead letters, want 2", line.DeadLetters)
	}
}
