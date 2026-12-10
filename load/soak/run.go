package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// hangAfter is how long a request may wait for its reply: one that waits
	// longer is a hang. The same limit holds for the requests of the harness.
	hangAfter = 5 * time.Second
	// sampleEvery is how often the state of the service is read.
	sampleEvery = 5 * time.Second
	// reconcileEvery is how often the service checks its ledger under the
	// load: far more often than the minute it takes by default, so that a
	// run of five minutes has dozens of checks and not five.
	reconcileEvery = 5 * time.Second
	// startTimeout is how long the service may take to answer its first
	// /healthz.
	startTimeout = 15 * time.Second
	// serviceShutdown is the time the service is given to stop.
	serviceShutdown = 10 * time.Second
	// stopGrace is how long a process that was asked to stop may take before
	// it is killed. It is longer than serviceShutdown, so a service that uses
	// its whole deadline still exits by itself and its exit code tells how
	// the stop went.
	stopGrace = serviceShutdown + 5*time.Second
	// k6Slack is the time k6 may take on top of the load: to start, to let
	// the last requests end and to write its summary.
	k6Slack = time.Minute
	// progressEvery: one sample in this many is printed.
	progressEvery = 6
)

// config is what the harness is told on its command line.
type config struct {
	Profile     string
	BudgetsPath string
	ScriptPath  string
	ServicePath string
	// ServiceAddr is the address the service is started on.
	ServiceAddr string
	K6Path      string
	// TracesEndpoint is the Collector endpoint the service exports spans to.
	TracesEndpoint string
	// CollectorHealthURL answers with 200 when the stand is up.
	CollectorHealthURL string
	ReportsDir         string
	SampleEvery        time.Duration
	// ReconcileEvery is how often the service is told to check its ledger
	// under the load.
	ReconcileEvery time.Duration
	// PostgresDSN is the connection string of wallet-service on the stand.
	// The service is given it, and the harness runs the operations of the
	// ledger by it. It comes from the environment, not from a flag: a
	// command line is printed by make and shown by ps.
	PostgresDSN string
}

// run does one load run: it starts the service, drives it with k6, samples
// it, judges the result, writes the report and stops everything it started.
//
// passed tells whether the run held its budgets. An error means there was no
// run to judge: the profile was refused, the stand is down or the service did
// not start.
func run(ctx context.Context, cfg config, logger *log.Logger) (passed bool, err error) {
	p, err := loadProfile(cfg.BudgetsPath, cfg.Profile)
	if err != nil {
		return false, err
	}
	serviceURL, err := localURL(cfg.ServiceAddr)
	if err != nil {
		return false, err
	}
	if p.LedgerRate > 0 && cfg.PostgresDSN == "" {
		return false, fmt.Errorf("profile %s runs operations of the ledger and %s is not set: `make load` takes it from .env", p.Name, dsnVariable)
	}

	client := newClient()
	defer client.CloseIdleConnections()

	if err := answers(ctx, client, cfg.CollectorHealthURL); err != nil {
		return false, fmt.Errorf("the stand is not up, run `make up` first: its Collector does not answer: %w", err)
	}
	// A service left over from another run would be measured instead of the
	// one started here.
	if answers(ctx, client, serviceURL+"/healthz") == nil {
		return false, fmt.Errorf("something already answers at %s: stop the wallet-service running there", serviceURL)
	}

	if err := os.MkdirAll(cfg.ReportsDir, 0o750); err != nil {
		return false, fmt.Errorf("create the reports directory: %w", err)
	}
	started := time.Now().UTC()
	base := filepath.Join(cfg.ReportsDir, p.Name+"-"+started.Format("20060102T150405Z"))
	serviceLog, k6Log := base+"-wallet.log", base+"-k6.log"
	// k6 resolves a relative path against its own idea of the working
	// directory, so it gets an absolute one.
	summaryPath, err := filepath.Abs(base + "-k6.json")
	if err != nil {
		return false, err
	}

	logger.Printf("profile %s: GET /healthz at %d requests/s and %d ledger operations/s for %s",
		p.Name, p.Rate, p.LedgerRate, time.Duration(p.Duration))

	serviceStarted := time.Now()
	service, err := startChild(serviceLog, stopGrace, serviceEnv(cfg), cfg.ServicePath)
	if err != nil {
		return false, err
	}
	// From here on every way out of this function stops the service.
	defer service.halt()
	if err := waitReady(ctx, client, service, serviceURL+"/healthz"); err != nil {
		return false, fmt.Errorf("%w; its log is %s", err, serviceLog)
	}
	logger.Printf("wallet-service is up on %s, its log is %s", cfg.ServiceAddr, serviceLog)

	// The operations of the ledger run beside the requests, for as long.
	// Deferred calls run last first: the operations are stopped and waited
	// for before their pool is closed.
	var ledgerEnded chan ledgerResult
	ledgerCtx, stopLedger := context.WithCancel(ctx)
	if p.LedgerRate > 0 {
		pool, err := openLedgerPool(ctx, cfg.PostgresDSN)
		if err != nil {
			stopLedger()
			return false, err
		}
		defer pool.Close()
		ledgerEnded = make(chan ledgerResult, 1)
		defer func() { <-ledgerEnded }()
		go func() {
			result := runLedgerLoad(ledgerCtx, pool, p.LedgerRate, time.Duration(p.Duration))
			ledgerEnded <- result
			// For the deferred wait, which may come after the result was
			// taken.
			close(ledgerEnded)
		}()
	}
	defer stopLedger()

	k6, err := startChild(k6Log, stopGrace, k6Env(os.Environ()), cfg.K6Path, k6Args(cfg, p, serviceURL, summaryPath)...)
	if err != nil {
		return false, err
	}
	defer k6.halt()

	loadStarted := time.Now()
	samples, failedSamples, abandoned := watch(ctx, client, cfg, p, service, k6, loadStarted, serviceStarted, serviceURL+"/metrics", logger)
	// Nothing has asked the service to stop yet: if it is gone, it crashed.
	// This is checked here and not only inside watch, so that a crash in the
	// last moment of the load, when k6 exits too, is not missed.
	serviceDied := service.hasExited()
	switch {
	case ctx.Err() != nil:
		// An interrupt from the terminal reaches k6 and the service as well,
		// and either may have exited before the harness noticed the signal.
		// The reason is the interrupt, and a load cut short is not judged.
		abandoned = "the run was interrupted"
	case serviceDied:
		abandoned = "the service exited during the run: " + service.ending()
	}

	k6.halt()
	loadEnded := abandoned == "" && k6.exitCode() == 0

	// The operations end with the requests: they were started first and
	// run for the same time. After a run that was cut short they are not
	// waited for. The service is stopped only after them: until the last
	// operation it goes on checking the ledger.
	var ledgerLoad *ledgerResult
	if ledgerEnded != nil {
		if !loadEnded {
			stopLedger()
		}
		result := <-ledgerEnded
		ledgerLoad = &result
	}

	// The samples so far show the ledger as the service last checked it
	// before the load ended: what the last operations left, no sample has
	// seen. So one more is taken, after the service has had the time for
	// another check.
	if ledgerLoad != nil && loadEnded {
		last, err := lastSample(ctx, client, checkWait(cfg.ReconcileEvery), loadStarted, serviceStarted, serviceURL+"/metrics")
		switch {
		case ctx.Err() != nil:
			abandoned, loadEnded = "the run was interrupted", false
		case err != nil:
			failedSamples++
			logger.Printf("the sample after the ledger load failed: %v", err)
		default:
			samples = append(samples, last)
		}
	}
	service.halt()

	rep := report{
		Profile:    p.Name,
		StartedAt:  started,
		Duration:   p.Duration,
		Rate:       p.Rate,
		LedgerRate: p.LedgerRate,
		Host:       thisHost(),
		Failures:   []string{},
		Samples:    samples,
	}
	fail := func(format string, args ...any) {
		rep.Failures = append(rep.Failures, fmt.Sprintf(format, args...))
	}

	switch {
	case abandoned != "":
		fail("%s", abandoned)
	case !loadEnded:
		fail("k6 failed: %s; its log is %s", k6.ending(), k6Log)
	}
	if failedSamples > 0 {
		fail("%d of %d samples failed: the service did not give its /metrics within %s",
			failedSamples, failedSamples+len(samples), hangAfter)
	}
	if !serviceDied && service.exitCode() != 0 {
		fail("the service did not stop cleanly within %s: %s; its log is %s",
			stopGrace, service.ending(), serviceLog)
	}

	if loadEnded {
		measured, err := readAndMeasure(p, summaryPath, samples, ledgerLoad)
		if err != nil {
			fail("%v", err)
		} else {
			rep.Outcome = &measured
			rep.Checks = judge(p.Budgets, measured)
		}
	}

	rep.Passed = len(rep.Failures) == 0 && allPass(rep.Checks)
	if err := rep.write(base); err != nil {
		return false, err
	}
	rep.print(logger)
	logger.Printf("report: %s.md and %s.json", base, base)
	return rep.Passed, nil
}

// watch samples the service while k6 runs. It returns when k6 or the service
// has exited, with abandoned empty, or when the run cannot go on for another
// reason, with that reason.
func watch(
	ctx context.Context, client *http.Client, cfg config, p profile,
	service, k6 *child, loadStarted, serviceStarted time.Time, metricsURL string, logger *log.Logger,
) (samples []sample, failed int, abandoned string) {
	ticker := time.NewTicker(cfg.SampleEvery)
	defer ticker.Stop()
	limit := time.NewTimer(time.Duration(p.Duration) + k6Slack)
	defer limit.Stop()

	take := func() {
		if ctx.Err() != nil {
			return
		}
		taken, err := takeSample(ctx, client, metricsURL, loadStarted, serviceStarted)
		if err != nil {
			failed++
			logger.Printf("%s: sample failed: %v", time.Since(loadStarted).Round(time.Second), err)
			return
		}
		if len(samples)%progressEvery == 0 {
			logger.Printf("%s: RSS %s MiB, %s goroutines, %s ledger violations, last ledger check %s s ago",
				taken.At.Round(time.Second), number(taken.RSSBytes/bytesInMiB), number(taken.Goroutines),
				number(taken.Violations), number(taken.ReconcileAge.Seconds()))
		}
		samples = append(samples, taken)
	}

	take()
	for {
		select {
		case <-ticker.C:
			take()
		case <-k6.exited:
			return samples, failed, ""
		case <-service.exited:
			// A crash: run finds the service gone and says so.
			return samples, failed, ""
		case <-limit.C:
			return samples, failed, fmt.Sprintf("k6 was still running %s after the load should have ended", k6Slack)
		case <-ctx.Done():
			return samples, failed, "the run was interrupted"
		}
	}
}

// takeSample reads the state of the service now.
func takeSample(ctx context.Context, client *http.Client, metricsURL string, loadStarted, serviceStarted time.Time) (sample, error) {
	at := time.Since(loadStarted)
	state, err := scrape(ctx, client, metricsURL)
	if err != nil {
		return sample{}, err
	}
	return sample{
		At:           at,
		RSSBytes:     state.RSSBytes,
		Goroutines:   state.Goroutines,
		Violations:   state.Violations,
		ReconcileAge: reconcileAge(time.Now(), state.LastReconcile, serviceStarted),
		PoolAcquired: state.PoolAcquired,
		PoolMax:      state.PoolMax,
	}, nil
}

// checkWait is how long after the last operation of the ledger the service
// has surely checked the ledger again: the interval between two checks, and
// a fifth of it for the check itself.
func checkWait(reconcileEvery time.Duration) time.Duration {
	return reconcileEvery + reconcileEvery/5
}

// lastSample waits and then reads the state of the service once more. A
// cancelled ctx ends the wait with its error.
func lastSample(ctx context.Context, client *http.Client, wait time.Duration, loadStarted, serviceStarted time.Time, metricsURL string) (sample, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return sample{}, ctx.Err()
	}
	return takeSample(ctx, client, metricsURL, loadStarted, serviceStarted)
}

// reconcileAge returns how long before now the service last checked its
// ledger with success. lastSuccess is the Unix time its metric shows, zero
// when no check has succeeded yet: the age is then counted from the start of
// the service, so that a service that never checks grows as old as the run.
func reconcileAge(now time.Time, lastSuccess float64, serviceStarted time.Time) time.Duration {
	seconds, fraction := math.Modf(lastSuccess)
	last := time.Unix(int64(seconds), int64(fraction*float64(time.Second)))
	if last.Before(serviceStarted) {
		last = serviceStarted
	}
	return max(now.Sub(last), 0)
}

// waitReady returns nil once the service answers its /healthz.
func waitReady(ctx context.Context, client *http.Client, service *child, healthzURL string) error {
	limit := time.NewTimer(startTimeout)
	defer limit.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()

	for {
		if answers(ctx, client, healthzURL) == nil {
			return nil
		}
		select {
		case <-retry.C:
		case <-service.exited:
			return fmt.Errorf("the service exited before it answered /healthz: %s", service.ending())
		case <-limit.C:
			return fmt.Errorf("the service did not answer /healthz within %s", startTimeout)
		case <-ctx.Done():
			return errors.New("interrupted while the service was starting")
		}
	}
}

// readAndMeasure reads the summary k6 has written and turns it, with the
// samples, into the outcome of the run.
func readAndMeasure(p profile, summaryPath string, samples []sample, ledgerLoad *ledgerResult) (outcome, error) {
	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return outcome{}, fmt.Errorf("read the summary of k6: %w", err)
	}
	var summary k6Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return outcome{}, fmt.Errorf("summary of k6 in %s: %w", summaryPath, err)
	}
	return measure(p, summary, samples, ledgerLoad)
}

// localURL returns the URL at which the harness reaches a service that
// listens on listenAddr.
func localURL(listenAddr string) (string, error) {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("service address %q: %w", listenAddr, err)
	}
	// A service on every interface is reached through loopback, by number:
	// the name localhost may resolve to IPv6 first.
	if host == "" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

// dsnVariable is the environment variable the connection string of the
// service comes in: to the harness from make, to the service from the
// harness.
const dsnVariable = "WALLET_POSTGRES_DSN"

// serviceEnv is the environment of the service: that of the harness with the
// service's own variables set. Of two values for one variable the later wins.
func serviceEnv(cfg config) []string {
	return append(os.Environ(),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		dsnVariable+"="+cfg.PostgresDSN,
		"WALLET_RECONCILE_INTERVAL="+cfg.ReconcileEvery.String(),
	)
}

// k6Env is the environment of k6: that of the harness without the
// connection string. k6 only sends requests to the service, and a secret is
// not handed to a process that has no use for it.
func k6Env(environ []string) []string {
	kept := make([]string, 0, len(environ))
	for _, entry := range environ {
		if !strings.HasPrefix(entry, dsnVariable+"=") {
			kept = append(kept, entry)
		}
	}
	return kept
}

func k6Args(cfg config, p profile, serviceURL, summaryPath string) []string {
	return []string{
		"run",
		// No progress bar: the output goes to a file.
		"--quiet",
		// k6 otherwise sends usage statistics to its vendor.
		"--no-usage-report",
		"--env", "BASE_URL=" + serviceURL,
		"--env", "RATE=" + strconv.Itoa(p.Rate),
		"--env", "DURATION=" + time.Duration(p.Duration).String(),
		"--env", "HANG_TIMEOUT=" + hangAfter.String(),
		"--env", "SUMMARY=" + summaryPath,
		cfg.ScriptPath,
	}
}
