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
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of run start real processes. The test binary plays all of them:
// started with childEnv set, it is wallet-service when it has no arguments,
// k6 when its first argument is "run" and the harness itself when it is
// harnessArg. The other variables tell the stand-ins how to misbehave.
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

	// standInLifetime is how long the stand-in service runs at the most. No
	// test needs it for longer than its load of 30 s.
	standInLifetime = 2 * time.Minute
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// theStand is the PostgreSQL the ledger operations of the harness run on and
// the Kafka its pipeline sends through: the service is a stand-in here, the
// database and the broker are not. It is set by TestMain before the first
// test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running. Each
// process the harness starts is waited for by a goroutine, so a leak here is
// also a process that was not stopped.
func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		if len(os.Args) > 1 && os.Args[1] == "run" {
			os.Exit(standInK6(os.Args[2:]))
		}
		if len(os.Args) > 1 && os.Args[1] == harnessArg {
			os.Args = append(os.Args[:1], os.Args[2:]...)
			os.Exit(realMain())
		}
		os.Exit(standInService())
	}
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "wallet",
			Histories: standtest.ServiceHistories("wallet", "inbox", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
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
		_, _ = io.WriteString(w, processMetricsText+fmt.Sprintf(ledgerMetricsFormat, found, lastCheck)+watchdogText)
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
	for _, variable := range []string{serviceDSNVariable, loadDSNVariable, statsDSNVariable} {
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
// a free address for the service and the test binary in both roles.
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
		K6Path:             self,
		TracesEndpoint:     "http://127.0.0.1:4318/v1/traces",
		CollectorHealthURL: collector.URL,
		ReportsDir:         filepath.Join(t.TempDir(), "reports"),
		SampleEvery:        20 * time.Millisecond,
		ReconcileEvery:     20 * time.Millisecond,
		KafkaBroker:        theStand.KafkaBrokers(t)[0],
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

// run runs the harness and fails the test if it leaves the service running.
func (h *harness) run(ctx context.Context, t *testing.T) (passed bool, err error) {
	t.Helper()
	passed, err = run(ctx, h.cfg, log.New(io.Discard, "", 0))

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
	if answers(context.Background(), client, "http://"+h.cfg.ServiceAddr+"/healthz") == nil {
		t.Error("the service still answers after the run: the harness left it running")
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
	// PipelineSamples are there only when the profile runs the pipeline.
	PipelineSamples []any `json:"pipeline_samples"`

	markdown string
}

const (
	// A second of load: long enough for dozens of samples at the test's
	// sampling interval, so the last two thirds of the run have a slope.
	shortSmoke = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "rss_peak_mib": 200}}}`
	// A load the tests never let run to its end.
	longSmoke = `{"smoke": {"rate": 10, "duration": "30s", "budgets": {"errors": 0}}}`

	cleanSummary = `{"requests": 10, "errors": 0, "hangs": 0, "dropped": 0, "latency_ms": {"p50": 0.5, "p95": 1, "p99": 2, "worst": 3}}`

	// A second of requests with 200 ledger operations beside them, and
	// every budget a run of a second can be judged by. The service is a
	// stand-in; the operations run on a real database.
	withLedger = `{"smoke": {"rate": 10, "ledger_rate": 200, "duration": "1s", "budgets": {
		"errors": 0, "ledger_errors": 0, "ledger_rate_share": 0.5, "ledger_latency_worst_ms": 2000,
		"ledger_invariant_violations": 0, "reconcile_age_worst_s": 0.5, "pool_in_use_share": 0.9}}}`
)

// RM-0001 AC-06: a run within its budgets passes, and anything else gives a failed
// run, which `make load` turns into a non-zero exit code. Either way the
// report is written and the processes are stopped.
func TestRunJudgesTheLoad(t *testing.T) {
	tests := []struct {
		name     string
		profiles string
		env      map[string]string
		// database is where the ledger operations of the profile run: a
		// database of the stand as `make up` leaves it, or one that has no
		// table, as when the migrations were not applied.
		database func(t *testing.T) string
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
			name:     "a run with ledger operations within its budgets passes",
			profiles: withLedger,
			env:      map[string]string{k6SummaryEnv: cleanSummary},
			database: newDatabase,
		},
		{
			name:         "a violation of the ledger invariants fails the run",
			profiles:     withLedger,
			env:          map[string]string{k6SummaryEnv: cleanSummary, serviceViolationsEnv: "2"},
			database:     newDatabase,
			wantExceeded: "invariant violations",
		},
		{
			// Zero violations prove nothing when nobody looked.
			name:         "a service that does not check its ledger fails the run",
			profiles:     withLedger,
			env:          map[string]string{k6SummaryEnv: cleanSummary, serviceNeverChecksEnv: "1"},
			database:     newDatabase,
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
			name:         "ledger operations that fail fail the run",
			profiles:     withLedger,
			env:          map[string]string{k6SummaryEnv: cleanSummary},
			database:     databaseWithoutTables,
			wantExceeded: "ledger errors",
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
			profiles:     `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "rss_peak_mib": 20}}}`,
			env:          map[string]string{k6SummaryEnv: cleanSummary},
			wantExceeded: "RSS peak",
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
			if tt.database != nil {
				h.cfg.LoadDSN = tt.database(t)
				// As under `make load`: the connection string is in the
				// environment of the harness, and so within reach of
				// everything it starts.
				t.Setenv(loadDSNVariable, h.cfg.LoadDSN)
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

			// The ledger operations are in the report exactly when the
			// profile runs them.
			ran := written.Outcome != nil && written.Outcome.Ledger != nil
			if ran != (tt.database != nil) {
				t.Fatalf("the report has ledger operations: %v, want %v", ran, tt.database != nil)
			}
			if ran {
				l := written.Outcome.Ledger
				if l.Operations < 100 {
					t.Errorf("%d ledger operations ended, want at least half of the 200 of the profile", l.Operations)
				}
				if failedAll := l.Errors == l.Operations; failedAll != (tt.wantExceeded == "ledger errors") {
					t.Errorf("%d of %d ledger operations failed (the first: %q)", l.Errors, l.Operations, l.FirstError)
				}
				if !strings.Contains(written.markdown, "## Ledger operations") {
					t.Errorf("Markdown report has no ledger operations:\n%s", written.markdown)
				}
			}
		})
	}
}

// What the last operations of the ledger leave is judged too. The samples
// taken while the load runs show the ledger as the service checked it before
// the load ended; here the service finds a violation only after that, and
// the one sample taken once the load is over is what fails the run.
func TestRunJudgesWhatTheLastOperationsLeft(t *testing.T) {
	const (
		// The service checks every 2.5 s, so the last sample comes 3 s
		// after the load of a second, about 4 s after the service started.
		reconcileEvery = 2500 * time.Millisecond
		// By then the load is over for a second and a half, and the last
		// sample is as far ahead.
		violationsAfter = 2700 * time.Millisecond
	)
	h := newHarness(t, "smoke", `{"smoke": {"rate": 10, "ledger_rate": 50, "duration": "1s", "budgets": {
		"errors": 0, "ledger_errors": 0, "ledger_invariant_violations": 0}}}`)
	h.cfg.ReconcileEvery = reconcileEvery
	h.cfg.LoadDSN = newDatabase(t)
	t.Setenv(k6SummaryEnv, cleanSummary)
	t.Setenv(serviceViolationsEnv, "2")
	t.Setenv(serviceViolationsAfterEnv, violationsAfter.String())
	// The stand-in k6 exits with its load, not a second later, so the
	// samples of the load end with the load.
	t.Setenv("GORACE", "atexit_sleep_ms=0")

	passed, err := h.run(context.Background(), t)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if passed {
		t.Error("the run passed, want the violations the service found after the last operation to fail it")
	}
	written := h.report(t)
	if written == nil {
		t.Fatal("no report was written")
	}
	if got := failed(written.Checks); got != "invariant violations" {
		t.Errorf("report shows exceeded checks %q, want the invariant violations", got)
	}
	if len(written.Failures) != 0 {
		t.Errorf("report names failures %q, want none", written.Failures)
	}

	last, _ := written.Samples[len(written.Samples)-1].(map[string]any)
	if last["ledger_invariant_violations"] != 2.0 {
		t.Errorf("the last sample shows %v violations, want the 2 the service found after the load", last["ledger_invariant_violations"])
	}
	if at, _ := last["at_seconds"].(float64); at < 1+checkWait(reconcileEvery).Seconds() {
		t.Errorf("the last sample was taken %v s into the run, want it after the load of 1 s and the %s the service has for its next check",
			at, checkWait(reconcileEvery))
	}
	for i, entry := range written.Samples[:len(written.Samples)-1] {
		if s, _ := entry.(map[string]any); s["ledger_invariant_violations"] != 0.0 {
			t.Logf("sample %d, taken during the load, already shows violations: the machine was too slow for this test to tell the last sample apart", i)
		}
	}
}

func TestLastSample(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, processMetricsText+fmt.Sprintf(ledgerMetricsFormat, 3, 0))
	}))
	defer server.Close()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	loadStarted := time.Now().Add(-time.Minute)

	t.Run("waits, then reads the service", func(t *testing.T) {
		const wait = 200 * time.Millisecond
		called := time.Now()
		got, err := lastSample(context.Background(), client, wait, loadStarted, loadStarted, server.URL)
		if err != nil {
			t.Fatalf("lastSample: %v", err)
		}
		if elapsed := time.Since(called); elapsed < wait {
			t.Errorf("lastSample returned after %s, want it to wait %s for the next check of the service", elapsed, wait)
		}
		if got.Violations != 3 || got.Goroutines != 61 || got.PoolMax != 10 {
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
		if _, err := lastSample(ctx, client, time.Minute, loadStarted, loadStarted, server.URL); !errors.Is(err, context.Canceled) {
			t.Errorf("lastSample = %v, want the interrupt", err)
		}
		if elapsed := time.Since(called); elapsed > 10*time.Second {
			t.Errorf("lastSample returned %s after the interrupt, want it not to wait its minute", elapsed)
		}
	})

	t.Run("a service that does not answer is an error", func(t *testing.T) {
		if _, err := lastSample(context.Background(), client, 0, loadStarted, loadStarted, "http://"+freeAddr(t)+"/metrics"); err == nil {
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

// databaseWithoutTables gives the test a database the role of the service
// can connect to and that has none of its tables, and returns the connection
// string to it.
func databaseWithoutTables(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// A database of the stand, for the address and the role in its
	// connection string.
	dsn, err := url.Parse(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatalf("parse the connection string of the stand: %v", err)
	}
	bare := strings.TrimPrefix(dsn.Path, "/") + "_bare"
	if err := theStand.Admin(ctx, "postgres", "CREATE DATABASE "+bare); err != nil {
		t.Fatalf("create a database without tables: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := theStand.Admin(ctx, "postgres", "DROP DATABASE "+bare+" WITH (FORCE)"); err != nil {
			t.Errorf("drop the database without tables: %v", err)
		}
	})
	dsn.Path = "/" + bare
	return dsn.String()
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
			wantErr: "a run of 4m0s with the budget rss_slope_mib_per_min is refused",
		},
		{
			// The same refusal for a profile that is not called soak: it
			// follows the budget. Nothing is started here either.
			name:    "another profile with the RSS slope budget shorter than five minutes",
			profile: "stress",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t,
					`{"stress": {"rate": 100, "duration": "4m", "budgets": {"errors": 0, "rss_slope_mib_per_min": 1}}}`)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "a run of 4m0s with the budget rss_slope_mib_per_min is refused",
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
			name:    "ledger operations without a connection string",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, withLedger)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN is not set",
		},
		{
			name:    "ledger operations with a connection string that is not one",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = writeBudgets(t, withLedger)
				h.cfg.LoadDSN = "user=wallet password = " + passwordOfTheTest + " host"
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN is not a connection string of PostgreSQL",
		},
		{
			name:    "ledger operations on a database that is down",
			profile: "smoke",
			change: func(t *testing.T, h *harness) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = writeBudgets(t, withLedger)
				h.cfg.LoadDSN = "postgres://wallet:" + passwordOfTheTest + "@" + freeAddr(t) + "/pocketbook?sslmode=disable"
			},
			wantErr: "the database of the stand does not answer",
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
