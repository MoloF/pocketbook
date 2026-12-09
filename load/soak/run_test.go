package main

import (
	"context"
	"encoding/json"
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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"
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
	// k6SummaryEnv is the summary k6 writes when its load has run.
	k6SummaryEnv = "SOAK_TEST_K6_SUMMARY"
	// k6ExitCodeEnv makes k6 exit with the code at once, without a summary.
	k6ExitCodeEnv = "SOAK_TEST_K6_EXIT_CODE"

	// standInLifetime is how long the stand-in service runs at the most. No
	// test needs it for longer than its load of 30 s.
	standInLifetime = 2 * time.Minute
)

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
	goleak.VerifyTestMain(m)
}

// standInService answers /healthz and /metrics like wallet-service and exits
// on SIGTERM.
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

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		if scrapes.Add(1) == failedScrape {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, metricsText)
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

	markdown string
}

const (
	// A second of load: long enough for dozens of samples at the test's
	// sampling interval, so the last two thirds of the run have a slope.
	shortSmoke = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "rss_peak_mib": 200}}}`
	// A load the tests never let run to its end.
	longSmoke = `{"smoke": {"rate": 10, "duration": "30s", "budgets": {"errors": 0}}}`

	cleanSummary = `{"requests": 10, "errors": 0, "hangs": 0, "dropped": 0, "latency_ms": {"p50": 0.5, "p95": 1, "p99": 2, "worst": 3}}`
)

// AC-06: a run within its budgets passes, and anything else gives a failed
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
			// AC-06, DEC-100005. The service binary does not exist: the
			// refusal comes before anything is started.
			name:    "a soak shorter than five minutes",
			profile: "soak",
			change: func(t *testing.T, h *harness) {
				h.cfg.BudgetsPath = writeBudgets(t, `{"soak": {"rate": 100, "duration": "4m", "budgets": `+allBudgets+`}}`)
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
