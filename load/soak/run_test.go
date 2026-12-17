package main

import (
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

const (
	// A second of load: long enough for dozens of samples at the test's
	// sampling interval, so the last two thirds of the run have a slope.
	shortSmoke = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {"errors": 0, "memory_peak_mib": 200}}}`
	// A load the tests never let run to its end.
	longSmoke = `{"smoke": {"rate": 10, "duration": "30s", "budgets": {"errors": 0}}}`

	cleanSummary = `{"requests": 10, "errors": 0, "hangs": 0, "dropped": 0, "latency_ms": {"p50": 0.5, "p95": 1, "p99": 2, "worst": 3}}`

	// A second of requests, with ledger and pool budgets.
	withLedgerBudgets = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {
		"errors": 0, "ledger_invariant_violations": 0, "reconcile_age_worst_s": 0.5, "pool_in_use_share": 0.9}}}`

	// A profile that places bets, and so has a feed: what the stand-in
	// service, which has no gRPC API, cannot take.
	withBets = `{"smoke": {"rate": 10, "bet_rate": 10, "read_rate": 1, "feed_rate": 1, "player_rate": 1, "duration": "1s", "budgets": {
		"errors": 0, "bet_errors": 0}}}`
)

// A run within its budgets passes, and anything else gives a failed run,
// which `make load` turns into a non-zero exit code. Either way the report
// is written and the processes are stopped.
func TestRun_judgesLoad(t *testing.T) {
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
			// A ledger check that hung in the service: its watchdog counted
			// it, and the budget counts the service's watchdog with the
			// harness's.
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

			checkJudgedReport(t, h.report(t), wantPassed, tt.wantFailure, tt.wantExceeded)
		})
	}
}

// checkJudgedReport checks a written report says whether the run passed,
// names wantFailure among its failures and shows wantExceeded as the
// exceeded checks; empty wants mean none.
func checkJudgedReport(t *testing.T, written *writtenReport, wantPassed bool, wantFailure, wantExceeded string) {
	t.Helper()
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

	if wantFailure == "" && len(written.Failures) != 0 {
		t.Errorf("report names failures %q, want none", written.Failures)
	}
	if wantFailure != "" && !strings.Contains(strings.Join(written.Failures, "\n"), wantFailure) {
		t.Errorf("report names failures %q, want one with %q", written.Failures, wantFailure)
	}
	if got := failed(written.Checks); got != wantExceeded {
		t.Errorf("report shows exceeded checks %q, want %q", got, wantExceeded)
	}
	if wantExceeded != "" && !strings.Contains(written.markdown, "EXCEEDED") {
		t.Errorf("Markdown report does not mark the exceeded budget:\n%s", written.markdown)
	}
}

// An interrupt must stop both processes and end the run without waiting for
// the load.
func TestRun_interrupted(t *testing.T) {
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
func TestRun_refuses(t *testing.T) {
	tests := []struct {
		name    string
		profile string
		change  func(t *testing.T, h *harnessRun)
		wantErr string
	}{
		{
			// Memory is judged on runs of five minutes or more. The
			// service binary does not exist: the refusal comes before
			// anything is started.
			name:    "a soak shorter than five minutes",
			profile: "soak",
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, `{"soak": {`+soaktest.SoakRates+`, "duration": "4m", "budgets": `+soaktest.AllBudgets+`}}`)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "a run of 4m0s with the budget memory_slope_mib_per_min is refused",
		},
		{
			// The same refusal for a profile that is not called soak: it
			// follows the budget. Nothing is started here either.
			name:    "another profile with the RSS slope budget shorter than five minutes",
			profile: "stress",
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t,
					`{"stress": {"rate": 100, "duration": "4m", "budgets": {"errors": 0, "memory_slope_mib_per_min": 1}}}`)
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "a run of 4m0s with the budget memory_slope_mib_per_min is refused",
		},
		{
			name:    "a stand that is down",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.CollectorHealthURL = "http://" + soaktest.FreeAddr(t) + "/"
			},
			wantErr: "the stand is not up, run `make up` first",
		},
		{
			name:    "a service already running at the address",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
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
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.ServicePath = filepath.Join(t.TempDir(), "absent")
			},
			wantErr: "start ",
		},
		{
			// Refused before anything is started: the service binary does
			// not exist.
			name:    "bets without the connection string of the harness",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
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
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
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
			change: func(t *testing.T, h *harnessRun) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = "user=wallet password = " + soaktest.PasswordOfTheTest + " host"
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN: not a connection string of PostgreSQL",
		},
		{
			name:    "bets on a database that is down",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = "postgres://wallet:" + soaktest.PasswordOfTheTest + "@" + soaktest.FreeAddr(t) + "/pocketbook?sslmode=disable"
			},
			wantErr: "WALLET_LOAD_POSTGRES_DSN: reach PostgreSQL",
		},
		{
			// The stand-in service has no gRPC API: a service that never
			// opens to bets is not waited for longer than its start. The
			// chain is up by then, and the harness stops it with the rest.
			name:    "bets with a service that never takes them",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
				t.Setenv(k6SummaryEnv, cleanSummary)
				chainTopics(t)
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
				h.cfg.WalletSettlementDSN = "postgres://wallet@db/wallet_settlement"
				h.cfg.SettlementDSN = "postgres://settlement@db/settlement"
				h.cfg.WorkerDSN = "postgres://wallet@db/wallet_worker"
				h.cfg.LoadDSN = newDatabase(t)
			},
			wantErr: "the service did not take bets within",
		},
		{
			// An old .env without it would keep line-service's names for
			// thirty days in the stand's Redis. Nothing is started.
			name:    "a feed without LINE_NAMES_TTL",
			profile: "smoke",
			change: func(t *testing.T, h *harnessRun) {
				h.cfg.BudgetsPath = soaktest.WriteBudgets(t, withBets)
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
			change: func(_ *testing.T, h *harnessRun) {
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
			if strings.Contains(err.Error(), soaktest.PasswordOfTheTest) {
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
func TestRun_serviceExitsAtOnce(t *testing.T) {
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
	if elapsed := time.Since(start); elapsed > chain.StartTimeout/2 {
		t.Errorf("run gave up after %s, want it not to wait for the start timeout of %s", elapsed, chain.StartTimeout)
	}
}

// SITE=off strips the site budgets without failing soak validation.
func TestProfileOf_withoutSite(t *testing.T) {
	with, err := profileOf(chain.Config{BudgetsPath: "../healthz.budgets.json", Profile: "soak"})
	if err != nil {
		t.Fatalf("the soak with the site: %v", err)
	}
	without, err := profileOf(chain.Config{BudgetsPath: "../healthz.budgets.json", Profile: "soak", WithoutSite: true})
	if err != nil {
		t.Fatalf("the soak without the site: %v", err)
	}
	if with.SiteRate == 0 || without.SiteRate != 0 {
		t.Errorf("site_rate is %d with the site and %d without, want it only with", with.SiteRate, without.SiteRate)
	}
	if !reflect.DeepEqual(without, with.WithoutSite()) {
		t.Errorf("the soak without the site is %+v, want the soak with every site budget unset", without)
	}
	if without.Budgets.LatencyP99Ms == nil || without.Budgets.MemorySlopeMiBPerMin == nil {
		t.Error("the budgets of the chain were dropped with those of the site")
	}
	isSite := func(c verdict.Check) bool {
		return strings.HasPrefix(c.Name, "site ") || strings.HasPrefix(c.Name, "web-proxy ")
	}
	if !slices.ContainsFunc(verdict.Judge(with.Budgets, measure.Outcome{Site: measuretest.HealthySite()}), isSite) {
		t.Error("the soak with the site judges nothing of a measured site")
	}
	for _, c := range verdict.Judge(without.Budgets, measure.Outcome{Site: measuretest.HealthySite()}) {
		if isSite(c) {
			t.Errorf("check %q is judged without the site", c.Name)
		}
	}
	if _, err := profileOf(chain.Config{BudgetsPath: "../healthz.budgets.json", Profile: "e2e", WithoutSite: true}); err == nil || !strings.Contains(err.Error(), "need the site") {
		t.Errorf("the end-to-end tests without the site: error %v, want a refusal", err)
	}
}

// The site runs with the bets unless SITE=off, and soak-ci has no site
// budgets: without the flag the site would run unjudged beside a chain whose
// budgets were measured without it.
func TestProfileOf_soakCI(t *testing.T) {
	_, err := profileOf(chain.Config{BudgetsPath: "../healthz.budgets.json", Profile: profile.SoakCIProfile})
	if err == nil || !strings.Contains(err.Error(), "run it with SITE=off") {
		t.Errorf("soak-ci with the site: error %v, want a refusal that names SITE=off", err)
	}
	p, err := profileOf(chain.Config{BudgetsPath: "../healthz.budgets.json", Profile: profile.SoakCIProfile, WithoutSite: true})
	if err != nil {
		t.Fatalf("soak-ci without the site: %v", err)
	}
	if p.SiteRate != 0 {
		t.Errorf("soak-ci asks for %d site pages a second, want none", p.SiteRate)
	}
}

// A run that judges the PgBouncer waits reads its connection strings' pools
// in every sample and judges each. A connection string whose pool never
// shows does not go through PgBouncer, and the run fails.
func TestRun_pgbouncerWaits(t *testing.T) {
	const profiles = `{"smoke": {"rate": 10, "duration": "1s", "budgets": {
		"errors": 0, "pgbouncer_wait_worst_ms": 100, "pgbouncer_wait_per_xact_ms": 5}}}`

	tests := []struct {
		name string
		// workerDSN is the stand-in service's background connection
		// string; it connects nowhere.
		workerDSN   func(service string) string
		wantFailure string
	}{
		{name: "the pool of the service", workerDSN: func(service string) string { return service }},
		{
			name: "a background whose pool never shows",
			workerDSN: func(service string) string {
				u, err := url.Parse(service)
				if err != nil {
					t.Fatal(err)
				}
				u.Path = "/wallet_worker"
				return u.String()
			},
			wantFailure: "SHOW POOLS has no pool wallet_worker/wallet",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", profiles)
			h.cfg.ServiceDSN = newDatabase(t)
			h.cfg.WorkerDSN = tt.workerDSN(h.cfg.ServiceDSN)
			h.cfg.StatsDSN = theStand.PgBouncerStats(t)
			// The stand-in service connects nowhere: the test goes through
			// the service's pool once, so that it shows.
			touchPool(t, h.cfg.ServiceDSN)
			t.Setenv(measure.StatsDSNVariable, h.cfg.StatsDSN)
			t.Setenv(k6SummaryEnv, cleanSummary)

			passed, err := h.run(context.Background(), t)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			written := h.report(t)
			if written == nil {
				t.Fatal("no report was written")
			}
			if tt.wantFailure != "" {
				if passed || !slices.ContainsFunc(written.Failures, func(f string) bool { return strings.Contains(f, tt.wantFailure) }) {
					t.Errorf("run passed = %v with failures %q, want a failure with %q", passed, written.Failures, tt.wantFailure)
				}
				return
			}
			if !passed {
				t.Fatalf("run failed: %q, checks %+v", written.Failures, written.Checks)
			}
			checkPoolJudged(t, written, h.cfg.ServiceDSN)
		})
	}
}

// touchPool connects through dsn once, so that its PgBouncer pool shows.
func touchPool(t *testing.T, dsn string) {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), dsn)
	if err == nil {
		_, err = conn.Exec(context.Background(), "SELECT 1")
		_ = conn.Close(context.Background())
	}
	if err != nil {
		t.Fatal(err)
	}
}

// checkPoolJudged checks the report passed both wait checks of dsn's pool
// and shows the pool in a row.
func checkPoolJudged(t *testing.T, written *writtenReport, dsn string) {
	t.Helper()
	pool, err := measure.ExpectedPool(dsn, chain.ServiceDSNVariable)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"PgBouncer wait worst " + pool.String(), "PgBouncer wait per transaction " + pool.String()} {
		if !slices.ContainsFunc(written.Checks, func(c verdict.Check) bool { return c.Name == name && c.Pass }) {
			t.Errorf("the checks %+v have no passed check %q", written.Checks, name)
		}
	}
	if !strings.Contains(written.markdown, "| "+pool.String()+" | ") {
		t.Errorf("the report has no row of the pool %s:\n%s", pool, written.markdown)
	}
}

// A sample the service did not give fails the run even when every budget
// holds: a slope over a series with a hole in it proves nothing.
func TestRun_sampleMissed(t *testing.T) {
	tests := []struct {
		name string
		// missed numbers the sample the service does not give.
		missed string
	}{
		{name: "the first sample", missed: "1"},
		{name: "a sample in the middle of the load", missed: "5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, "smoke", shortSmoke)
			t.Setenv(k6SummaryEnv, cleanSummary)
			t.Setenv(serviceFailScrapeEnv, tt.missed)
			// A stand-in built with the race detector would otherwise sleep
			// for a second before each clean exit.
			t.Setenv("GORACE", "atexit_sleep_ms=0")

			passed, err := h.run(context.Background(), t)
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if passed {
				t.Error("a run with a missed sample passed")
			}

			written := h.report(t)
			if written == nil {
				t.Fatal("no report was written")
			}
			if written.Passed {
				t.Error("report says the run passed")
			}
			// The budgets hold: the missed sample alone fails the run.
			if got := failed(written.Checks); got != "" {
				t.Errorf("report shows exceeded checks %q, want none", got)
			}
			if len(written.Failures) != 1 ||
				!strings.HasPrefix(written.Failures[0], "1 of ") ||
				!strings.Contains(written.Failures[0], "samples failed") {
				t.Errorf("report names failures %q, want only the one missed sample", written.Failures)
			}
		})
	}
}
