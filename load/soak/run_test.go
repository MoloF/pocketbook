package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of run start real processes. The test binary plays all of them:
// started with childEnv set, it is k6 when its first argument is "run", the
// harness itself when it is harnessArg, and otherwise the service whose
// address it was given — line-service with LINE_HTTP_ADDR, feed-simulator
// with FEED_HTTP_ADDR, wallet-service with WALLET_HTTP_ADDR. The harness
// gives each child exactly one of the three. The other variables tell the
// stand-ins how to misbehave.
const (
	childEnv = "SOAK_TEST_CHILD"
	// harnessArg comes before the flags of the harness; the rest of the
	// command line is what `make load` would pass.
	harnessArg = "harness"
	// serviceExitAfterEnv makes the service exit with code 3 after the given
	// time, as a crash would.
	serviceExitAfterEnv = "SOAK_TEST_SERVICE_EXIT_AFTER"
	// serviceStopCodeEnv is the exit code of the service when it is asked to
	// stop; 0 unless set.
	serviceStopCodeEnv = "SOAK_TEST_SERVICE_STOP_CODE"
	// serviceIgnoreStopEnv makes the service ignore SIGTERM, as one that
	// hangs in its shutdown does.
	serviceIgnoreStopEnv = "SOAK_TEST_SERVICE_IGNORE_STOP"
	// serviceFailScrapeEnv is the number of the one request for /metrics the
	// service answers with 503, counted from 1.
	serviceFailScrapeEnv = "SOAK_TEST_SERVICE_FAIL_SCRAPE"
	// serviceViolationsEnv is the number of violations of the ledger
	// invariants the service reports; 0 unless set.
	serviceViolationsEnv = "SOAK_TEST_SERVICE_VIOLATIONS"
	// serviceNeverChecksEnv makes the service report that no check of its
	// ledger has succeeded, as one whose checks fail every time does.
	serviceNeverChecksEnv = "SOAK_TEST_SERVICE_NEVER_CHECKS"
	// serviceViolationsAfterEnv is how long after its start the service
	// begins to report the violations of serviceViolationsEnv; from the
	// start unless set.
	serviceViolationsAfterEnv = "SOAK_TEST_SERVICE_VIOLATIONS_AFTER"
	// serviceWatchdogStallsEnv is the number of stalls the watchdog of the
	// service reports; none, and no counter at all, unless set.
	serviceWatchdogStallsEnv = "SOAK_TEST_SERVICE_WATCHDOG_STALLS"
	// k6SummaryEnv is the summary k6 writes when its load has run.
	k6SummaryEnv = "SOAK_TEST_K6_SUMMARY"
	// k6ExitCodeEnv makes k6 exit with the code at once, without a summary.
	k6ExitCodeEnv = "SOAK_TEST_K6_EXIT_CODE"

	// k6SawTheConnectionString is the exit code of the stand-in k6 that
	// finds the connection string of the service in its environment.
	k6SawTheConnectionString = 9
	// childSawASecret is the exit code of a stand-in that finds a secret of
	// the run in its environment that it has no use for.
	childSawASecret = 8
	// lineSelectionsEnv is what the stand-in line-service reports as
	// line_selections; 0 unless set.
	lineSelectionsEnv = "SOAK_TEST_LINE_SELECTIONS"

	// standInLifetime is how long the stand-in service runs at the most. No
	// test needs it for longer than its load of 30 s.
	standInLifetime = 2 * time.Minute
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// theStand is the PostgreSQL and the Kafka of the tests of the harness: the
// service is a stand-in here, the database, PgBouncer and the broker are
// not. It is set by TestMain before the first test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running. Each
// process the harness starts is waited for by a goroutine, so a leak here is
// also a process that was not stopped.
func TestMain(m *testing.M) {
	// The tests judge the RSS on every system, as the runner of CI does: a
	// test of the footprint of macOS turns it on for itself.
	footprintMeasured = false
	if os.Getenv(childEnv) != "" {
		if len(os.Args) > 1 && os.Args[1] == "run" {
			os.Exit(standInK6(os.Args[2:]))
		}
		if len(os.Args) > 1 && os.Args[1] == harnessArg {
			os.Args = append(os.Args[:1], os.Args[2:]...)
			os.Exit(realMain())
		}
		if addr := os.Getenv("LINE_HTTP_ADDR"); addr != "" {
			os.Exit(standInLine(addr))
		}
		if addr := os.Getenv("FEED_HTTP_ADDR"); addr != "" {
			os.Exit(standInFeed(addr))
		}
		os.Exit(standInService())
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "idem", "inbox", "outbox"),
		},
		Kafka: true,
		Redis: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// chainTopicsOnce makes the three topics of the chain in the Kafka of the
// package: the harness reads them from their ends, and the broker of the
// tests creates no topic by itself.
var chainTopicsOnce sync.Once

func chainTopics(t *testing.T) {
	t.Helper()
	chainTopicsOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, topic := range []string{feedTopic, resultsTopic, lineTopic} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
}

// serveUntilStopped answers the routes on addr until SIGTERM, and returns
// the exit code of the stand-in.
func serveUntilStopped(addr string, mux *http.ServeMux) int {
	terminated := make(chan os.Signal, 1)
	signal.Notify(terminated, syscall.SIGTERM)

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return 2
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()

	select {
	case <-terminated:
		return 0
	case <-time.After(standInLifetime):
		return 5
	}
}

// sawASecret reports whether the environment holds one of the secrets of the
// run: a stand-in that must not have it exits with childSawASecret.
func sawASecret(variables ...string) bool {
	for _, variable := range variables {
		if os.Getenv(variable) != "" {
			return true
		}
	}
	return false
}

// standInLine answers /healthz and /metrics like line-service. It needs the
// password of its user of Redis and no connection string, and none of the
// harness's own secrets.
func standInLine(addr string) int {
	if sawASecret(serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable, redisPasswordVariable) ||
		os.Getenv(lineRedisPasswordVariable) == "" {
		return childSawASecret
	}
	selections, _ := strconv.Atoi(os.Getenv(lineSelectionsEnv))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, fmt.Sprintf(lineMetricsFormat, selections, float64(time.Now().UnixNano())/float64(time.Second)))
	})
	return serveUntilStopped(addr, mux)
}

// standInFeed answers /healthz and /metrics like feed-simulator. It needs a
// seed and nothing secret at all.
func standInFeed(addr string) int {
	if sawASecret(serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable,
		redisPasswordVariable, lineRedisPasswordVariable) || os.Getenv("FEED_SEED") == "" {
		return childSawASecret
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, feedMetricsText)
	})
	if code := serveUntilStopped(addr, mux); code != 0 {
		return code
	}
	stopCode, _ := strconv.Atoi(os.Getenv(feedStopCodeEnv))
	return stopCode
}

// newDatabase gives the test a database of its own and returns the
// connection string to it.
func newDatabase(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return theStand.NewDatabase(ctx, t)
}

// standInService answers /healthz and /metrics like wallet-service and exits
// on SIGTERM. Its ledger is sound and checked a moment before every scrape,
// unless the test says otherwise.
func standInService() int {
	// The signal is dealt with before the port is opened: a test that has
	// seen the service answer can rely on what SIGTERM will do to it.
	var terminated chan os.Signal
	if os.Getenv(serviceIgnoreStopEnv) != "" {
		signal.Ignore(syscall.SIGTERM)
	} else {
		terminated = make(chan os.Signal, 1)
		signal.Notify(terminated, syscall.SIGTERM)
	}

	selections, _ := strconv.Atoi(os.Getenv(lineSelectionsEnv))
	failedScrape, _ := strconv.ParseInt(os.Getenv(serviceFailScrapeEnv), 10, 64)
	var scrapes atomic.Int64
	violations, _ := strconv.Atoi(os.Getenv(serviceViolationsEnv))
	violationsAfter, _ := time.ParseDuration(os.Getenv(serviceViolationsAfterEnv))
	violationsFrom := time.Now().Add(violationsAfter)
	neverChecks := os.Getenv(serviceNeverChecksEnv) != ""
	watchdogText := ""
	if stalls, err := strconv.Atoi(os.Getenv(serviceWatchdogStallsEnv)); err == nil {
		watchdogText = fmt.Sprintf("# TYPE watchdog_stalls_total counter\nwatchdog_stalls_total{loop=\"ledger-reconcile\"} %d\n", stalls)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		if scrapes.Add(1) == failedScrape {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		lastCheck := float64(time.Now().UnixNano()) / float64(time.Second)
		if neverChecks {
			lastCheck = 0
		}
		found := violations
		if time.Now().Before(violationsFrom) {
			found = 0
		}
		_, _ = io.WriteString(w, processMetricsText+fmt.Sprintf(ledgerMetricsFormat, found, lastCheck, selections)+watchdogText)
	})

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", os.Getenv("WALLET_HTTP_ADDR"))
	if err != nil {
		return 2
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()

	var crash <-chan time.Time
	if after, err := time.ParseDuration(os.Getenv(serviceExitAfterEnv)); err == nil {
		crash = time.After(after)
	}
	select {
	case <-crash:
		return 3
	case <-terminated:
		code, _ := strconv.Atoi(os.Getenv(serviceStopCodeEnv))
		return code
	case <-time.After(standInLifetime):
		// A harness that lost its service fails its test, and the process it
		// left behind ends here instead of running on the machine for ever.
		return 5
	}
}

// standInK6 waits for the DURATION it is given, as a load would take, and
// writes the summary of the test to the SUMMARY file. Asked to stop earlier,
// it exits without one.
func standInK6(args []string) int {
	if code, err := strconv.Atoi(os.Getenv(k6ExitCodeEnv)); err == nil {
		return code
	}
	// k6 has no use for a connection string: a harness that hands one over
	// fails its run here.
	for _, variable := range []string{serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable} {
		if os.Getenv(variable) != "" {
			return k6SawTheConnectionString
		}
	}

	env := map[string]string{}
	for i, arg := range args {
		if arg == "--env" && i+1 < len(args) {
			key, value, _ := strings.Cut(args[i+1], "=")
			env[key] = value
		}
	}
	load, err := time.ParseDuration(env["DURATION"])
	if err != nil {
		return 2
	}

	terminated := make(chan os.Signal, 1)
	signal.Notify(terminated, syscall.SIGTERM)
	select {
	case <-terminated:
		return 0
	case <-time.After(load):
	}
	if err := os.WriteFile(env["SUMMARY"], []byte(os.Getenv(k6SummaryEnv)), 0o600); err != nil {
		return 2
	}
	return 0
}

// passwordOfTheTest stands in a connection string where a real password
// would: no error of the harness may show it.
const passwordOfTheTest = "pa55word-of-the-test"

// harness is a run of the harness prepared by a test: a stand that answers,
// a free address for every process it starts and the test binary in all of
// their roles.
type harness struct {
	cfg config
}

func newHarness(t *testing.T, profileName, profiles string) *harness {
	t.Helper()
	t.Setenv(childEnv, "1")

	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)

	return &harness{cfg: config{
		Profile:            profileName,
		BudgetsPath:        writeBudgets(t, profiles),
		ScriptPath:         "healthz.js",
		ServicePath:        self,
		ServiceAddr:        freeAddr(t),
		ServiceGRPCAddr:    freeAddr(t),
		LinePath:           self,
		LineAddr:           freeAddr(t),
		FeedPath:           self,
		FeedAddr:           freeAddr(t),
		K6Path:             self,
		TracesEndpoint:     "http://127.0.0.1:4318/v1/traces",
		CollectorHealthURL: collector.URL,
		ReportsDir:         filepath.Join(t.TempDir(), "reports"),
		SpansDir:           t.TempDir(),
		SampleEvery:        20 * time.Millisecond,
		ReconcileEvery:     20 * time.Millisecond,
		// The waits at the end of a run are the service's own numbers: the
		// tests use short ones, as with the checks of the ledger.
		LineRemoveAfter:   200 * time.Millisecond,
		CatalogSyncEvery:  20 * time.Millisecond,
		KafkaBroker:       theStand.KafkaBrokers(t)[0],
		RedisAddr:         theStand.RedisAddr(t),
		RedisUser:         "line_load",
		RedisKeys:         adminScan(t),
		RedisPoolSize:     2,
		RedisPassword:     theStand.RedisPassword(t, "line_load"),
		LineRedisPassword: theStand.RedisPassword(t, "line"),
		LineNamesTTL:      "6h",
	}}
}

// freeAddr returns a loopback address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

// run runs the harness and fails the test if it leaves any of the processes
// it started running.
func (h *harness) run(ctx context.Context, t *testing.T) (passed bool, err error) {
	t.Helper()
	passed, err = run(ctx, h.cfg, log.New(io.Discard, "", 0))

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	for name, addr := range map[string]string{
		walletProcess: h.cfg.ServiceAddr,
		lineProcess:   h.cfg.LineAddr,
		feedProcess:   h.cfg.FeedAddr,
	} {
		if answers(context.Background(), client, "http://"+addr+"/healthz") == nil {
			t.Errorf("%s still answers after the run: the harness left it running", name)
		}
	}
	return passed, err
}

// report returns the report the run has written, or nil if there is none.
func (h *harness) report(t *testing.T) *writtenReport {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(h.cfg.ReportsDir, h.cfg.Profile+"-*Z.json"))
	if err != nil {
		t.Fatalf("look for the report: %v", err)
	}
	if len(paths) == 0 {
		return nil
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatalf("read the report: %v", err)
	}
	var written writtenReport
	if err := json.Unmarshal(data, &written); err != nil {
		t.Fatalf("report %s is not JSON: %v", paths[0], err)
	}
	markdown, err := os.ReadFile(strings.TrimSuffix(paths[0], ".json") + ".md")
	if err != nil {
		t.Fatalf("read the Markdown report: %v", err)
	}
	written.markdown = string(markdown)
	return &written
}

// writtenReport is the part of a report file the tests look at.
type writtenReport struct {
	Passed   bool     `json:"passed"`
	Failures []string `json:"failures"`
	Checks   []check  `json:"checks"`
	Samples  []any    `json:"samples"`
	Outcome  *outcome `json:"outcome"`

	markdown string
}

const (
	// A second of load: long enough for dozens of samples at the test's
	// sampling interval, so the last two thirds of the run have a slope.
	shortSmoke = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "memory_peak_mib": 200}}}`
	// A load the tests never let run to its end.
	longSmoke = `{"smoke": {"rate": 10, "duration": "30s", "budgets": {"errors": 0}}}`

	cleanSummary = `{"requests": 10, "errors": 0, "hangs": 0, "dropped": 0, "latency_ms": {"p50": 0.5, "p95": 1, "p99": 2, "worst": 3}}`

	// A second of requests, and the budgets of what the service says of
	// its ledger and its pools.
	withLedgerBudgets = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {
		"errors": 0, "ledger_invariant_violations": 0, "reconcile_age_worst_s": 0.5, "pool_in_use_share": 0.9}}}`

	// A profile that places bets, and so has a feed: what the stand-in
	// service, which has no gRPC API, cannot take.
	withBets = `{"smoke": {"rate": 10, "bet_rate": 10, "read_rate": 1, "feed_rate": 1, "player_rate": 1, "duration": "1s", "budgets": {
		"errors": 0, "bet_errors": 0}}}`
)

// RM-0001 AC-06: a run within its budgets passes, and anything else gives a failed
// run, which `make load` turns into a non-zero exit code. Either way the
// report is written and the processes are stopped.
func TestRunJudgesTheLoad(t *testing.T) {
	tests := []struct {
		name     string
		profiles string
		env      map[string]string
		// wantFailure is a part of the failure the report must name, and
		// wantExceeded the check it must show as exceeded; with both empty
		// the run passes.
		wantFailure  string
		wantExceeded string
	}{
		{
			name:     "a run within its budgets passes",
			profiles: shortSmoke,
			env:      map[string]string{k6SummaryEnv: cleanSummary},
		},
		{
			name:     "a run with the budgets of the ledger and the pools within them passes",
			profiles: withLedgerBudgets,
			env:      map[string]string{k6SummaryEnv: cleanSummary},
		},
		{
			name:         "a violation of the ledger invariants fails the run",
			profiles:     withLedgerBudgets,
			env:          map[string]string{k6SummaryEnv: cleanSummary, serviceViolationsEnv: "2"},
			wantExceeded: "invariant violations",
		},
		{
			// Zero violations prove nothing when nobody looked.
			name:         "a service that does not check its ledger fails the run",
			profiles:     withLedgerBudgets,
			env:          map[string]string{k6SummaryEnv: cleanSummary, serviceNeverChecksEnv: "1"},
			wantExceeded: "reconcile age worst",
		},
		{
			// A check of the ledger that hung in the service: its watchdog
			// counted it, and the budget counts the watchdog of the service
			// with the one of the harness.
			name:         "a stall the watchdog of the service reports fails the run",
			profiles:     `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "watchdog_stalls": 0}}}`,
			env:          map[string]string{k6SummaryEnv: cleanSummary, serviceWatchdogStallsEnv: "1"},
			wantExceeded: "watchdog stalls",
		},
		{
			name:     "a watchdog of the service that reports no stall passes",
			profiles: `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "watchdog_stalls": 0}}}`,
			env:      map[string]string{k6SummaryEnv: cleanSummary, serviceWatchdogStallsEnv: "0"},
		},
		{
			name:         "errors over the budget fail the run",
			profiles:     shortSmoke,
			env:          map[string]string{k6SummaryEnv: `{"requests": 10, "errors": 2, "latency_ms": {}}`},
			wantExceeded: "errors",
		},
		{
			// The stand-in service reports 28 MiB.
			name:         "memory over the budget fails the run",
			profiles:     `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "memory_peak_mib": 20}}}`,
			env:          map[string]string{k6SummaryEnv: cleanSummary},
			wantExceeded: "memory peak",
		},
		{
			name:        "a load that sent nothing fails the run",
			profiles:    shortSmoke,
			env:         map[string]string{k6SummaryEnv: `{"requests": 0, "errors": 0, "latency_ms": {}}`},
			wantFailure: "k6 sent no requests",
		},
		{
			name:        "k6 that fails fails the run",
			profiles:    shortSmoke,
			env:         map[string]string{k6ExitCodeEnv: "107"},
			wantFailure: "k6 failed: exit status 107",
		},
		{
			name:        "a service that crashes under load fails the run",
			profiles:    longSmoke,
			env:         map[string]string{k6SummaryEnv: cleanSummary, serviceExitAfterEnv: "300ms"},
			wantFailure: "the service exited during the run: exit status 3",
		},
		{
			name:        "a service that does not stop cleanly fails the run",
			profiles:    shortSmoke,
			env:         map[string]string{k6SummaryEnv: cleanSummary, serviceStopCodeEnv: "1"},
			wantFailure: "the service did not stop cleanly",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", tt.profiles)
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			wantPassed := tt.wantFailure == "" && tt.wantExceeded == ""

			start := time.Now()
			passed, err := h.run(context.Background(), t)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if passed != wantPassed {
				t.Errorf("run passed = %v, want %v", passed, wantPassed)
			}
			// The load of longSmoke is cut short, not waited for.
			if elapsed := time.Since(start); elapsed > 20*time.Second {
				t.Errorf("run took %s", elapsed)
			}

			written := h.report(t)
			if written == nil {
				t.Fatal("no report was written")
			}
			if written.Passed != wantPassed {
				t.Errorf("report says passed = %v, want %v", written.Passed, wantPassed)
			}
			wantVerdict := "FAIL"
			if wantPassed {
				wantVerdict = "PASS"
			}
			if !strings.Contains(written.markdown, "# Load report: smoke, "+wantVerdict) {
				t.Errorf("Markdown report does not say %s:\n%s", wantVerdict, written.markdown)
			}
			if len(written.Samples) == 0 {
				t.Error("report has no samples of the service")
			}

			if tt.wantFailure == "" && len(written.Failures) != 0 {
				t.Errorf("report names failures %q, want none", written.Failures)
			}
			if tt.wantFailure != "" && !strings.Contains(strings.Join(written.Failures, "\n"), tt.wantFailure) {
				t.Errorf("report names failures %q, want one with %q", written.Failures, tt.wantFailure)
			}
			if got := failed(written.Checks); got != tt.wantExceeded {
				t.Errorf("report shows exceeded checks %q, want %q", got, tt.wantExceeded)
			}
			if tt.wantExceeded != "" && !strings.Contains(written.markdown, "EXCEEDED") {
				t.Errorf("Markdown report does not mark the exceeded budget:\n%s", written.markdown)
			}

		})
	}
}

func TestLastSample(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, processMetricsText+fmt.Sprintf(ledgerMetricsFormat, 3, 0, 480))
	}))
	defer server.Close()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	loadStarted := time.Now().Add(-time.Minute)

	t.Run("waits, then reads the service", func(t *testing.T) {
		const wait = 200 * time.Millisecond
		called := time.Now()
		got, err := lastSample(context.Background(), client, wait, loadStarted, loadStarted, server.URL, "wallet")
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
		if _, err := lastSample(ctx, client, time.Minute, loadStarted, loadStarted, server.URL, "wallet"); !errors.Is(err, context.Canceled) {
			t.Errorf("lastSample = %v, want the interrupt", err)
		}
		if elapsed := time.Since(called); elapsed > 10*time.Second {
			t.Errorf("lastSample returned %s after the interrupt, want it not to wait its minute", elapsed)
		}
	})

	t.Run("a service that does not answer is an error", func(t *testing.T) {
		if _, err := lastSample(context.Background(), client, 0, loadStarted, loadStarted, "http://"+freeAddr(t)+"/metrics", "wallet"); err == nil {
			t.Error("lastSample succeeded with nothing listening, want an error")
		}
	})

	if got := checkWait(5 * time.Second); got != 6*time.Second {
		t.Errorf("checkWait(5s) = %s, want 6s: the interval and a fifth of it", got)
	}
}

// The environment k6 is started with is that of the harness less the
// connection strings, wherever in it a string is and however often.
func TestK6EnvLeavesTheConnectionStringsOut(t *testing.T) {
	tests := []struct {
		name    string
		environ []string
		want    []string
	}{
		{name: "nothing to leave out", environ: []string{"PATH=/bin", "HOME=/home"}, want: []string{"PATH=/bin", "HOME=/home"}},
		{name: "the connection string of the service", environ: []string{"PATH=/bin", "WALLET_POSTGRES_DSN=postgres://wallet:secret@db/pocketbook", "HOME=/home"}, want: []string{"PATH=/bin", "HOME=/home"}},
		{name: "the connection string of the load", environ: []string{"PATH=/bin", "WALLET_LOAD_POSTGRES_DSN=postgres://wallet:secret@db/wallet_load"}, want: []string{"PATH=/bin"}},
		{name: "the connection string of the console", environ: []string{"PGBOUNCER_STATS_DSN=postgres://pgbouncer_stats:secret@db/pgbouncer", "HOME=/home"}, want: []string{"HOME=/home"}},
		{name: "set twice", environ: []string{"WALLET_POSTGRES_DSN=a", "PATH=/bin", "WALLET_POSTGRES_DSN=b"}, want: []string{"PATH=/bin"}},
		{name: "set and empty", environ: []string{"WALLET_POSTGRES_DSN=", "PATH=/bin"}, want: []string{"PATH=/bin"}},
		// Other variables stay, the ones that only start alike too.
		{name: "a name that starts the same", environ: []string{"WALLET_POSTGRES_DSN_FILE=/run/dsn", "WALLET_HTTP_ADDR=:8081"}, want: []string{"WALLET_POSTGRES_DSN_FILE=/run/dsn", "WALLET_HTTP_ADDR=:8081"}},
		{name: "empty environment", environ: nil, want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := k6Env(tt.environ)
			if len(got) != len(tt.want) {
				t.Fatalf("k6Env = %q, want %q", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("k6Env = %q, want %q", got, tt.want)
				}
			}
		})
	}
}

// Every child gets the secrets it needs and no other: a password or a
// connection string is not handed to a process that has no use for it. The
// password of the harness's own user of Redis stays with the harness.
func TestEachChildGetsOnlyTheSecretsItNeeds(t *testing.T) {
	// The environment of the harness holds every secret, as `make load`
	// hands it over.
	for _, variable := range secretVariables {
		t.Setenv(variable, "from-the-environment")
	}
	cfg := config{
		ServiceDSN:          "postgres://wallet:given@db/wallet",
		WorkerDSN:           "postgres://wallet:given@db/wallet_worker",
		WalletSettlementDSN: "postgres://wallet:given@db/wallet_settlement",
		SettlementDSN:       "postgres://settlement:given@db/settlement",
		SettlementAddr:      "0.0.0.0:8088",
		LineRedisPassword:   "the-password-of-line",
		LineNamesTTL:        "6h",
		RedisPassword:       "the-password-of-the-load",
		ServiceAddr:         "0.0.0.0:8081",
		LineAddr:            "0.0.0.0:8082",
		FeedAddr:            "0.0.0.0:8083",
		KafkaBroker:         "localhost:9092",
		LineRemoveAfter:     30 * time.Second,
		CatalogSyncEvery:    time.Second,
	}
	p := profile{FeedRate: 100, ResultCorrectionShare: 0.05}

	tests := []struct {
		name string
		env  []string
		// want are the variables the child must have, with their values;
		// wantAbsent those it must not have at all.
		want       map[string]string
		wantAbsent []string
	}{
		{
			name: "wallet-service: its three connection strings",
			env:  serviceEnv(cfg),
			want: map[string]string{
				serviceDSNVariable:          cfg.ServiceDSN,
				workerDSNVariable:           cfg.WorkerDSN,
				walletSettlementDSNVariable: cfg.WalletSettlementDSN,
				"WALLET_HTTP_ADDR":          cfg.ServiceAddr,
			},
			wantAbsent: []string{loadDSNVariable, statsDSNVariable, settlementDSNVariable, lineRedisPasswordVariable, redisPasswordVariable},
		},
		{
			name: "settlement-service: its own connection string",
			env:  settlementEnv(cfg),
			want: map[string]string{
				settlementDSNVariable:         cfg.SettlementDSN,
				"SETTLEMENT_ADMIN_ADDR":       cfg.SettlementAddr,
				"SETTLEMENT_KAFKA_BROKERS":    cfg.KafkaBroker,
				"SETTLEMENT_SHUTDOWN_TIMEOUT": serviceShutdown.String(),
			},
			wantAbsent: []string{
				serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable,
				lineRedisPasswordVariable, redisPasswordVariable, keycloakSecretVariable, bffRedisPasswordVariable, ticketKeyVariable,
			},
		},
		{
			name: "line-service: the password of its user of Redis",
			env:  lineEnv(cfg),
			want: map[string]string{
				lineRedisPasswordVariable:    cfg.LineRedisPassword,
				lineNamesTTLVariable:         "6h",
				"LINE_HTTP_ADDR":             cfg.LineAddr,
				"LINE_KAFKA_BROKERS":         cfg.KafkaBroker,
				"LINE_REMOVE_AFTER":          "30s",
				"LINE_CATALOG_SYNC_INTERVAL": "1s",
				"LINE_SHUTDOWN_TIMEOUT":      serviceShutdown.String(),
			},
			wantAbsent: []string{serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable, redisPasswordVariable},
		},
		{
			name: "feed-simulator: no secret at all, and the scenario of the run",
			env:  feedEnv(cfg, p, 7),
			want: map[string]string{
				"FEED_SEED":                    "7",
				"FEED_RATE":                    "100",
				"FEED_RESULT_CORRECTION_SHARE": "0.05",
				"FEED_RESULT_CORRECTION_DELAY": "10s",
				"FEED_HTTP_ADDR":               cfg.FeedAddr,
				"FEED_KAFKA_BROKERS":           cfg.KafkaBroker,
			},
			wantAbsent: []string{
				serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable,
				lineRedisPasswordVariable, redisPasswordVariable,
			},
		},
		{
			name: "k6: nothing but the requests it sends",
			env:  k6Env(os.Environ()),
			wantAbsent: []string{
				serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable, settlementDSNVariable,
				lineRedisPasswordVariable, redisPasswordVariable,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, want := range tt.want {
				if got, set := lastValueOf(tt.env, name); !set || got != want {
					t.Errorf("%s = %q (set: %v), want %q", name, got, set, want)
				}
			}
			for _, name := range tt.wantAbsent {
				if got, set := lastValueOf(tt.env, name); set {
					t.Errorf("the child gets %s = %q, want it left out", name, got)
				}
			}
		})
	}
}

// lastValueOf is the value a list of KEY=value strings gives a variable: the
// last one, as the environment of a process takes it.
func lastValueOf(environ []string, name string) (value string, set bool) {
	for _, entry := range environ {
		if key, found, _ := strings.Cut(entry, "="); key == name {
			value, set = found, true
		}
	}
	return value, set
}

// An interrupt must stop both processes and end the run without waiting for
// the load.
func TestRunStopsEverythingWhenInterrupted(t *testing.T) {
	h := newHarness(t, "smoke", longSmoke)
	t.Setenv(k6SummaryEnv, cleanSummary)

	ctx, interrupt := context.WithCancel(context.Background())
	time.AfterFunc(500*time.Millisecond, interrupt)
	defer interrupt()

	start := time.Now()
	passed, err := h.run(ctx, t)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if passed {
		t.Error("an interrupted run passed")
	}
	if elapsed := time.Since(start); elapsed > 20*time.Second {
		t.Errorf("run returned %s after the interrupt, want it not to wait for the load of 30 s", elapsed)
	}
	written := h.report(t)
	if written == nil || !strings.Contains(strings.Join(written.Failures, "\n"), "interrupted") {
		t.Errorf("report = %+v, want the interrupt named as the failure", written)
	}
}

// Without a run to judge, run returns an error, starts nothing it would have
// to stop and writes no report.
func TestRunRefuses(t *testing.T) {
	tests := []struct {
		name    string
		profile string
		change  func(t *testing.T, h *harness)
		wantErr string
	}{
		{
			// RM-0001 AC-06, DEC-100005. The service binary does not exist: the
			// refusal comes before anything is started.
			name:    "a soak shorter than five minutes",
			profile: "soak",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, `{"soak": {`+soakRates+`, "duration": "4m", "budgets": `+allBudgets+`}}`)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "a run of 4m0s with the budget memory_slope_mib_per_min is refused",
		},
		{
			// The same refusal for a profile that is not called soak: it
			// follows the budget. Nothing is started here either.
			name:    "another profile with the RSS slope budget shorter than five minutes",
			profile: "stress",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t,
					`{"stress": {"rate": 100, "duration": "4m", "budgets": {"errors": 0, "memory_slope_mib_per_min": 1}}}`)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "a run of 4m0s with the budget memory_slope_mib_per_min is refused",
		},
		{
			name:    "a stand that is down",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.CollectorHealthURL = "http://" + freeAddr(t) + "/"
			},
			wantErr: "the stand is not up, run `make up` first",
		},
		{
			name:    "a service already running at the address",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
				}))
				t.Cleanup(other.Close)
				h.cfg.ServiceAddr = strings.TrimPrefix(other.URL, "http://")
			},
			wantErr: "something already answers",
		},
		{
			name:    "a service binary that is missing",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "start ",
		},
		{
			// Refused before anything is started: the service binary does
			// not exist.
			name:    "bets without the connection string of the harness",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN is not set",
		},
		{
			name:    "bets without the connection string of the background of the service",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.LoadDSN = "postgres://wallet@db/wallet_load"
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "WALLET_WORKER_POSTGRES_DSN is not set",
		},
		{
			name:    "bets with a connection string of the harness that is not one",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = "user=wallet password = " + passwordOfTheTest + " host"
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN is not a connection string of PostgreSQL",
		},
		{
			name:    "bets on a database that is down",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = "postgres://wallet:" + passwordOfTheTest + "@" + freeAddr(t) + "/pocketbook?sslmode=disable"
			},
			wantErr: "the database of the stand does not answer",
		},
		{
			// The stand-in service has no gRPC API: a service that never
			// opens to bets is not waited for longer than its start. The
			// chain is up by then, and the harness stops it with the rest.
			name:    "bets with a service that never takes them",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				chainTopics(t)
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = newDatabase(t)
			},
			wantErr: "the service did not take bets within",
		},
		{
			// An old .env without it would give line-service its thirty
			// days in the Redis of the stand. Nothing is started.
			name:    "a feed without LINE_NAMES_TTL",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = "postgres://wallet@db/wallet_load"
				h.cfg.LineNamesTTL = ""
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "LINE_NAMES_TTL is not set",
		},
		{
			name:    "a service address without a port",
			profile: "smoke",
			change: func(_ *testing.T, h *harness) {
				h.cfg.ServiceAddr = "localhost"
			},
			wantErr: "service address",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, tt.profile, shortSmoke)
			tt.change(t, h)

			passed, err := run(context.Background(), h.cfg, log.New(io.Discard, "", 0))
			if err == nil {
				t.Fatalf("run succeeded (passed = %v), want an error with %q", passed, tt.wantErr)
			}
			if passed {
				t.Error("a run that was refused passed")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("run error = %q, want it to contain %q", err, tt.wantErr)
			}
			if strings.Contains(err.Error(), passwordOfTheTest) {
				t.Errorf("run error shows the password of the connection string: %q", err)
			}
			if h.report(t) != nil {
				t.Error("a report was written for a run that did not happen")
			}
		})
	}
}

// A service that cannot start, here because its port is taken by a program
// that is not a wallet-service, is not waited for.
func TestRunGivesUpOnAServiceThatExitsAtOnce(t *testing.T) {
	h := newHarness(t, "smoke", shortSmoke)

	var listenConfig net.ListenConfig
	taken, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	accepting := make(chan struct{})
	go func() {
		defer close(accepting)
		for {
			conn, err := taken.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = taken.Close()
		<-accepting
	})
	h.cfg.ServiceAddr = taken.Addr().String()

	start := time.Now()
	_, err = run(context.Background(), h.cfg, log.New(io.Discard, "", 0))
	if err == nil || !strings.Contains(err.Error(), "the service exited before it answered /healthz: exit status 2") {
		t.Errorf("run error = %v, want the early exit of the service", err)
	}
	if elapsed := time.Since(start); elapsed > startTimeout/2 {
		t.Errorf("run gave up after %s, want it not to wait for the start timeout of %s", elapsed, startTimeout)
	}
}
