package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
	"github.com/MoloF/pocketbook/load/soak/verdict"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The run tests start real processes, all played by the test binary.
// Started with childEnv set, it is k6 when its first argument is "run", the
// harness itself when it is harnessArg, and otherwise the service whose
// address it was given: line-service with LINE_HTTP_ADDR, feed-simulator
// with FEED_HTTP_ADDR, wallet-service with WALLET_HTTP_ADDR. The harness
// gives each child exactly one of the three. The other variables tell the
// stand-ins how to misbehave.
const (
	childEnv = "SOAK_TEST_CHILD"
	// harnessArg comes before the harness's flags; the rest of the command
	// line is what `make load` would pass.
	harnessArg = "harness"
	// serviceExitAfterEnv makes the service exit with code 3 after the given
	// time, as a crash would.
	serviceExitAfterEnv = "SOAK_TEST_SERVICE_EXIT_AFTER"
	// serviceStopCodeEnv is the service's exit code when asked to stop; 0
	// unless set.
	serviceStopCodeEnv = "SOAK_TEST_SERVICE_STOP_CODE"
	// serviceIgnoreStopEnv makes the service ignore SIGTERM, as one that
	// hangs in its shutdown does.
	serviceIgnoreStopEnv = "SOAK_TEST_SERVICE_IGNORE_STOP"
	// serviceFailScrapeEnv numbers the one /metrics request the service
	// answers with 503, counted from 1.
	serviceFailScrapeEnv = "SOAK_TEST_SERVICE_FAIL_SCRAPE"
	// serviceViolationsEnv is the ledger invariant violations the service
	// reports; 0 unless set.
	serviceViolationsEnv = "SOAK_TEST_SERVICE_VIOLATIONS"
	// serviceNeverChecksEnv makes the service report no successful ledger
	// check, as one whose checks always fail does.
	serviceNeverChecksEnv = "SOAK_TEST_SERVICE_NEVER_CHECKS"
	// serviceViolationsAfterEnv is how long after its start the service
	// begins to report serviceViolationsEnv; from the start unless set.
	serviceViolationsAfterEnv = "SOAK_TEST_SERVICE_VIOLATIONS_AFTER"
	// serviceWatchdogStallsEnv is the stalls the service's watchdog reports;
	// none, and no counter at all, unless set.
	serviceWatchdogStallsEnv = "SOAK_TEST_SERVICE_WATCHDOG_STALLS"
	// k6SummaryEnv is the summary k6 writes when its load has run.
	k6SummaryEnv = "SOAK_TEST_K6_SUMMARY"
	// k6ExitCodeEnv makes k6 exit with the code at once, without a summary.
	k6ExitCodeEnv = "SOAK_TEST_K6_EXIT_CODE"
	// k6HangEnv makes k6 run past its DURATION until it is stopped.
	k6HangEnv = "SOAK_TEST_K6_HANG"

	// k6SawTheConnectionString is the stand-in k6's exit code when it finds
	// the service's connection string in its environment.
	k6SawTheConnectionString = 9
	// childSawASecret is a stand-in's exit code when it finds a run secret
	// in its environment that it has no use for.
	childSawASecret = 8
	// lineSelectionsEnv is what the stand-in line-service reports as
	// line_selections; 0 unless set.
	lineSelectionsEnv = "SOAK_TEST_LINE_SELECTIONS"

	// standInLifetime caps the stand-in service's life. No test needs it
	// longer than its 30 s load.
	standInLifetime = 2 * time.Minute
)

// feedStopCodeEnv is the stand-in feed-simulator's exit code when asked to
// stop; 0 unless set.
const feedStopCodeEnv = "SOAK_TEST_FEED_STOP_CODE"

// repoRoot is the repository root, from this package's directory.
const repoRoot = "../.."

// theStand is the harness tests' PostgreSQL, PgBouncer, Kafka and Redis:
// the service is a stand-in here, they are not. TestMain sets it before the
// first test.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running. Each
// process the harness starts is waited for by a goroutine, so a leak here is
// also a process that was not stopped.
func TestMain(m *testing.M) {
	// The tests judge the RSS on every system, as the CI runner does; a
	// footprint test turns footprints on for itself.
	measure.FootprintMeasured = false
	if os.Getenv(childEnv) != "" {
		os.Exit(runAsChild())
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

// runAsChild plays the program the harness started this binary as, and
// returns its exit code.
func runAsChild() int {
	if len(os.Args) > 1 && os.Args[1] == "run" {
		return standInK6(os.Args[2:])
	}
	if len(os.Args) > 1 && os.Args[1] == harnessArg {
		os.Args = append(os.Args[:1], os.Args[2:]...)
		return realMain()
	}
	if addr := os.Getenv("LINE_HTTP_ADDR"); addr != "" {
		return standInLine(addr)
	}
	if addr := os.Getenv("FEED_HTTP_ADDR"); addr != "" {
		return standInFeed(addr)
	}
	return standInService()
}

// chainTopicsOnce makes the chain's three topics on the test broker: the
// harness reads them from their ends, and the broker creates no topic by
// itself.
var chainTopicsOnce sync.Once

func chainTopics(t *testing.T) {
	t.Helper()
	chainTopicsOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, topic := range []string{measure.FeedTopic, measure.ResultsTopic, measure.LineTopic} {
			theStand.CreateTopic(ctx, t, topic, 1)
		}
	})
}

// sawASecret reports whether the environment holds one of the run's
// secrets: a stand-in that must not have it exits with childSawASecret.
func sawASecret(variables ...string) bool {
	for _, variable := range variables {
		if os.Getenv(variable) != "" {
			return true
		}
	}
	return false
}

// standInLine answers /healthz and /metrics like line-service. It needs its
// Redis user's password, no connection string, and none of the harness's
// own secrets.
func standInLine(addr string) int {
	if sawASecret(chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable, measure.RedisPasswordVariable) ||
		os.Getenv(chain.LineRedisPasswordVariable) == "" {
		return childSawASecret
	}
	selections, _ := strconv.Atoi(os.Getenv(lineSelectionsEnv))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, fmt.Sprintf(soaktest.LineMetricsFormat, selections, float64(time.Now().UnixNano())/float64(time.Second)))
	})
	return soaktest.ServeUntilStopped(addr, mux, standInLifetime)
}

// standInFeed answers /healthz and /metrics like feed-simulator. It needs a
// seed and nothing secret at all.
func standInFeed(addr string) int {
	if sawASecret(chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable,
		measure.RedisPasswordVariable, chain.LineRedisPasswordVariable) || os.Getenv("FEED_SEED") == "" {
		return childSawASecret
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, soaktest.FeedMetricsText)
	})
	if code := soaktest.ServeUntilStopped(addr, mux, standInLifetime); code != 0 {
		return code
	}
	stopCode, _ := strconv.Atoi(os.Getenv(feedStopCodeEnv))
	return stopCode
}

// newDatabase gives the test a database of its own and returns its
// connection string.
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
		_, _ = io.WriteString(w, soaktest.ProcessMetricsText+fmt.Sprintf(soaktest.LedgerMetricsFormat, found, lastCheck, selections)+watchdogText)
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
// writes the test's summary to the SUMMARY file. Asked to stop earlier, it
// exits without one.
func standInK6(args []string) int {
	if code, err := strconv.Atoi(os.Getenv(k6ExitCodeEnv)); err == nil {
		return code
	}
	// k6 has no use for a connection string: a harness that hands one over
	// fails its run here.
	for _, variable := range []string{chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable} {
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
	if os.Getenv(k6HangEnv) != "" {
		load = standInLifetime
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

// failed lists the names of the checks that did not pass.
func failed(checks []verdict.Check) string {
	var names []string
	for _, c := range checks {
		if !c.Pass {
			names = append(names, c.Name)
		}
	}
	return strings.Join(names, ", ")
}

func TestOnOff(t *testing.T) {
	tests := []struct {
		value   string
		want    bool
		wantErr bool
	}{
		{"on", true, false},
		{"off", false, false},
		{"of", false, true},
		{"", false, true},
	}
	for _, tt := range tests {
		got, err := onOff("with-site", tt.value)
		if got != tt.want || (err != nil) != tt.wantErr {
			t.Errorf("onOff(%q) = %v, %v; want %v, error %v", tt.value, got, err, tt.want, tt.wantErr)
		}
	}
}
