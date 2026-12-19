package measure

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// metricsText is a whole /metrics of a service that is well.
var metricsText = soaktest.ProcessMetricsText + fmt.Sprintf(soaktest.LedgerMetricsFormat, 0, 1.7965e+09, 480)

// wellPools are the pools of metricsText.
var wellPools = map[string]PoolUse{
	"requests":   {Acquired: 1, Max: 10, Waits: 2, WaitSeconds: 0.004},
	"worker":     {Acquired: 2, Max: 4, Waits: 7, WaitSeconds: 0.25},
	"settlement": {Acquired: 3, Max: 4, Waits: 2, WaitSeconds: 0.003},
}

// well is what metricsText says, the numbers of the test changed by change.
func well(change func(*WalletScraped)) WalletScraped {
	state := WalletScraped{
		RSSBytes: 28 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 61,
		Violations: 0, LastReconcile: 1.7965e+09,
		Pools:         wellPools,
		OutboxPending: 3, OutboxAge: 0.25, ProjectionLag: 0.5,
		LineSelections: 480,
		DeadLetters:    map[string]float64{},
	}
	change(&state)
	return state
}

func TestParseMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    WalletScraped
		wantErr bool
	}{
		{name: "every gauge", text: metricsText, want: well(func(*WalletScraped) {})},
		{
			name: "violations and a service that never checked its ledger",
			text: soaktest.ProcessMetricsText + fmt.Sprintf(soaktest.LedgerMetricsFormat, 3, 0, 480),
			want: well(func(s *WalletScraped) { s.Violations, s.LastReconcile = 3, 0 }),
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
			want: well(func(s *WalletScraped) { s.WatchdogStalls, s.ConsumerLag = 3, 9 }),
		},
		{
			// A series comes with the first dead letter of a group, and the
			// groups are kept apart: the run names the one that sent it.
			name: "dead letters by consumer group",
			text: metricsText + "# TYPE dlq_messages_total counter\n" +
				"dlq_messages_total{group=\"wallet-line\",topic=\"line.odds\"} 2\n" +
				"dlq_messages_total{group=\"wallet-player\",topic=\"player.events\"} 1\n",
			want: well(func(s *WalletScraped) { s.DeadLetters = map[string]float64{WalletLineGroup: 2, WalletPlayersGroup: 1} }),
		},
		{name: "no resident memory", text: withoutIn(metricsText, "process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: withoutIn(metricsText, "go_goroutines"), wantErr: true},
		{name: "no stacks of the goroutines", text: withoutIn(metricsText, "go_memstats_stack_inuse_bytes"), wantErr: true},
		{name: "no violations", text: withoutIn(metricsText, "ledger_invariant_violations"), wantErr: true},
		{name: "no time of the last ledger check", text: withoutIn(metricsText, "ledger_reconcile_last_success_timestamp_seconds"), wantErr: true},
		{name: "no connections in use", text: withoutIn(metricsText, "db_pool_acquired_connections"), wantErr: true},
		{name: "no size of the pools", text: withoutIn(metricsText, "db_pool_max_connections"), wantErr: true},
		// The wait of a pool is what judges the background: a service that
		// stopped serving it would pass on nothing.
		{name: "no waits of the pools", text: withoutIn(metricsText, "db_pool_acquire_waits_total"), wantErr: true},
		{name: "no time the pools waited", text: withoutIn(metricsText, "db_pool_acquire_wait_seconds_total"), wantErr: true},
		{name: "no pool of the background", text: withoutIn(metricsText, `pool="worker"`), wantErr: true},
		{name: "no outbox", text: withoutIn(metricsText, "outbox_oldest_age_seconds"), wantErr: true},
		{name: "no lag of the line", text: withoutIn(metricsText, "projection_lag_seconds"), wantErr: true},
		{name: "no selections of the line", text: withoutIn(metricsText, "line_selections"), wantErr: true},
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

// wallet-service's settlement.events consumer lag is judged with the
// settlement, not with the players' consumer.
func TestParseMetrics_settlementLag(t *testing.T) {
	text := metricsText + `# TYPE kafka_consumer_lag gauge
kafka_consumer_lag{group="wallet-player",partition="0",topic="player.events"} 3
kafka_consumer_lag{group="wallet-settlement",partition="0",topic="settlement.events"} 40
kafka_consumer_lag{group="wallet-settlement",partition="1",topic="settlement.events"} 2
`
	got, err := parseMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	if got.ConsumerLag != 3 || got.SettlementLag != 42 {
		t.Errorf("lag of the players %v, of the settlements %v; want 3 and 42", got.ConsumerLag, got.SettlementLag)
	}
}

// A service that does not answer must cost the harness its timeout and no
// more: the harness itself must not hang on what it measures.
func TestScrape_hangingService(t *testing.T) {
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

	state, err := ScrapeWallet(ctx, client, server.URL+"/metrics")
	if err != nil || state.RSSBytes != 28*MiB || state.Goroutines != 61 || state.Pools["requests"].Max != 10 {
		t.Errorf("scrape of /metrics = %+v, %v; want 28 MiB, 61 goroutines, a pool of 10 and no error", state, err)
	}
	if err := harness.Answers(ctx, client, server.URL+"/metrics"); err != nil {
		t.Errorf("answers = %v for a 200, want nil", err)
	}
	if err := harness.Answers(ctx, client, server.URL+"/busy"); err == nil {
		t.Error("answers = nil for a 503, want an error")
	}

	start := time.Now()
	if _, err := ScrapeWallet(ctx, client, server.URL+"/hang"); err == nil {
		t.Error("scrape of a request that is never answered succeeded, want an error")
	}
	if elapsed := time.Since(start); elapsed > 10*timeout {
		t.Errorf("scrape gave up after %s, want about the timeout of %s", elapsed, timeout)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := harness.Answers(cancelled, client, server.URL+"/metrics"); err == nil {
		t.Error("answers = nil with a cancelled context, want an error")
	}
}

// A dead letter on /metrics of either service reaches its sample: the
// harness reads the counter of every wallet-service consumer group, and
// that of line-service's feed consumer. The reserve of the runtime of
// wallet-service reaches its sample too.
func TestTakeSample_deadLetters(t *testing.T) {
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
	client := harness.NewClient()
	defer client.CloseIdleConnections()

	now := time.Now()
	taken, err := TakeSample(context.Background(), client, server.URL+"/wallet", "wallet", now, now)
	if err != nil {
		t.Fatal(err)
	}
	if got := taken.DeadLetters[WalletLineGroup]; got != 1 {
		t.Errorf("the sample of wallet-service has %v dead letters of %s, want 1", got, WalletLineGroup)
	}
	if taken.RuntimeReserveBytes != 3.5*MiB {
		t.Errorf("the sample of wallet-service has a reserve of %v MiB, want 3.5", taken.RuntimeReserveBytes/MiB)
	}
	line, err := ScrapeLine(context.Background(), client, server.URL+"/line")
	if err != nil {
		t.Fatal(err)
	}
	if line.DeadLetters != 2 {
		t.Errorf("the sample of line-service has %v dead letters, want 2", line.DeadLetters)
	}
}

func TestLastSample(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, soaktest.ProcessMetricsText+fmt.Sprintf(soaktest.LedgerMetricsFormat, 3, 0, 480))
	}))
	defer server.Close()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	loadStarted := time.Now().Add(-time.Minute)

	t.Run("waits, then reads the service", func(t *testing.T) {
		const wait = 200 * time.Millisecond
		called := time.Now()
		got, err := LastSample(context.Background(), client, wait, loadStarted, loadStarted, server.URL, "wallet")
		if err != nil {
			t.Fatalf("lastSample: %v", err)
		}
		if elapsed := time.Since(called); elapsed < wait {
			t.Errorf("lastSample returned after %s, want it to wait %s for the next check of the service", elapsed, wait)
		}
		if got.Violations != 3 || got.Goroutines != 61 || got.Pools["requests"].Max != 10 {
			t.Errorf("lastSample = %+v, want what the service reports: 3 violations, 61 goroutines, a pool of 10", got)
		}
		if got.At < time.Minute+wait {
			t.Errorf("the sample is dated %s into the run, want it after the wait", got.At)
		}
	})

	t.Run("an interrupt ends the wait", func(t *testing.T) {
		ctx, interrupt := context.WithCancel(context.Background())
		interrupt()
		called := time.Now()
		if _, err := LastSample(ctx, client, time.Minute, loadStarted, loadStarted, server.URL, "wallet"); !errors.Is(err, context.Canceled) {
			t.Errorf("lastSample = %v, want the interrupt", err)
		}
		if elapsed := time.Since(called); elapsed > 10*time.Second {
			t.Errorf("lastSample returned %s after the interrupt, want it not to wait its minute", elapsed)
		}
	})

	t.Run("a service that does not answer is an error", func(t *testing.T) {
		if _, err := LastSample(context.Background(), client, 0, loadStarted, loadStarted, "http://"+soaktest.FreeAddr(t)+"/metrics", "wallet"); err == nil {
			t.Error("lastSample succeeded with nothing listening, want an error")
		}
	})

	if got := CheckWait(5 * time.Second); got != 6*time.Second {
		t.Errorf("checkWait(5s) = %s, want 6s: the interval and a fifth of it", got)
	}
}

// The age of the last successful check of the ledger, as a sample sees it.
func TestReconcileAge(t *testing.T) {
	serviceStarted := time.Unix(1_796_860_000, 0)
	unix := func(at time.Time) float64 { return float64(at.UnixNano()) / float64(time.Second) }

	tests := []struct {
		name        string
		now         time.Time
		lastSuccess float64
		want        time.Duration
	}{
		{
			name:        "a check two seconds ago",
			now:         serviceStarted.Add(60 * time.Second),
			lastSuccess: unix(serviceStarted.Add(58 * time.Second)),
			want:        2 * time.Second,
		},
		{
			// No check has succeeded: the age is that of the service, and
			// grows with the run.
			name:        "a service that has not checked yet",
			now:         serviceStarted.Add(300 * time.Millisecond),
			lastSuccess: 0,
			want:        300 * time.Millisecond,
		},
		{
			name:        "a service that never checks",
			now:         serviceStarted.Add(5 * time.Minute),
			lastSuccess: 0,
			want:        5 * time.Minute,
		},
		{
			// The clock of the sample read a moment before the check ended.
			name:        "a check later than the sample",
			now:         serviceStarted.Add(10 * time.Second),
			lastSuccess: unix(serviceStarted.Add(10*time.Second + time.Millisecond)),
			want:        0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ReconcileAge(tt.now, tt.lastSuccess, serviceStarted)
			// The metric is a float64 of seconds: a Unix time of today keeps
			// less than a microsecond of it.
			if difference := (got - tt.want).Abs(); difference > time.Microsecond {
				t.Errorf("reconcileAge = %s, want %s", got, tt.want)
			}
		})
	}
}
