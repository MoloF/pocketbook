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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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
	// The connection strings come from the environment, not from flags: a
	// command line is printed by make and shown by ps.
	//
	// ServiceDSN is the one of wallet-service on the stand, through
	// PgBouncer: the service is given it.
	ServiceDSN string
	// LoadDSN is the one of the harness, through PgBouncer to an alias of
	// its own: the operations of the ledger and the pipeline run by it, on
	// the database of the service, and cannot take the connections of the
	// service.
	LoadDSN string
	// StatsDSN is the one of the console of statistics of PgBouncer, where
	// the harness reads the waits of the pools.
	StatsDSN string
	// KafkaBroker is the address of the Kafka of the stand, which the
	// pipeline of the harness sends its events through.
	KafkaBroker string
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
	if (p.LedgerRate > 0 || p.PipelineRate > 0) && cfg.LoadDSN == "" {
		return false, fmt.Errorf("profile %s works on the database of the stand and %s is not set: `make load` takes it from .env", p.Name, loadDSNVariable)
	}
	// The pools of PgBouncer whose waits are judged: nil when the profile
	// does not judge them.
	var pools []poolKey
	if p.Budgets.PgBouncerWaitWorstMs != nil {
		if pools, err = poolsToWatch(cfg, p); err != nil {
			return false, err
		}
	}
	if p.PipelineRate > 0 && cfg.KafkaBroker == "" {
		return false, fmt.Errorf("profile %s runs the pipeline and the address of Kafka is not given: `make load` takes it from .env", p.Name)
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
	serviceLog, k6Log, pipelineLog := base+"-wallet.log", base+"-k6.log", base+"-pipeline.log"
	// k6 resolves a relative path against its own idea of the working
	// directory, so it gets an absolute one.
	summaryPath, err := filepath.Abs(base + "-k6.json")
	if err != nil {
		return false, err
	}

	logger.Printf("profile %s: GET /healthz at %d requests/s, %d ledger operations/s and %d pipeline events/s for %s",
		p.Name, p.Rate, p.LedgerRate, p.PipelineRate, time.Duration(p.Duration))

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

	// What the two loads of the harness need is made ready before either
	// starts, so that they start together and with the requests: the pool
	// of the ledger load, then the relay and the consumer of the pipeline.
	var ledgerPool *pgxpool.Pool
	if p.LedgerRate > 0 {
		ledgerPool, err = openLedgerPool(ctx, cfg.LoadDSN)
		if err != nil {
			return false, err
		}
		defer ledgerPool.Close()
	}
	var line *pipeline
	if p.PipelineRate > 0 {
		line, err = startPipeline(ctx, pipelineConfig{
			DSN: cfg.LoadDSN, Broker: cfg.KafkaBroker, Length: time.Duration(p.Duration),
			LogPath: pipelineLog, DumpDir: cfg.ReportsDir,
		})
		if err != nil {
			return false, err
		}
		defer line.stop()
		logger.Printf("the pipeline is up on the topic %s, its log is %s", pipelineTopic, pipelineLog)
	}

	// The operations of the ledger and the events of the pipeline run beside
	// the requests, for as long. Deferred calls run last first: both loads
	// are stopped and waited for before what they work on is closed.
	loadCtx, stopLoads := context.WithCancel(ctx)
	var ledgerEnded chan ledgerResult
	if ledgerPool != nil {
		ledgerEnded = make(chan ledgerResult, 1)
		defer func() { <-ledgerEnded }()
		go func() {
			result := runLedgerLoad(loadCtx, ledgerPool, p.LedgerRate, time.Duration(p.Duration))
			ledgerEnded <- result
			// For the deferred wait, which may come after the result was
			// taken.
			close(ledgerEnded)
		}()
	}
	var writersEnded chan struct{}
	if line != nil {
		writersEnded = make(chan struct{})
		defer func() { <-writersEnded }()
		go func() {
			defer close(writersEnded)
			line.write(loadCtx, p.PipelineRate, time.Duration(p.Duration))
		}()
	}
	defer stopLoads()

	k6, err := startChild(k6Log, stopGrace, k6Env(os.Environ()), cfg.K6Path, k6Args(cfg, p, serviceURL, summaryPath)...)
	if err != nil {
		return false, err
	}
	defer k6.halt()

	loadStarted := time.Now()
	if pools != nil {
		logger.Printf("the waits in PgBouncer are read from its console, the pools %s are watched", poolNames(pools))
	}
	seen := watch(ctx, client, cfg, p, service, k6, line, pools, loadStarted, serviceStarted, serviceURL+"/metrics", logger)
	samples, pipelineSamples, abandoned := seen.samples, seen.pipeline, seen.abandoned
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

	// The operations and the events end with the requests: they were
	// started first and run for the same time. A run that was cut short
	// stops them where they are. The service is stopped only after them:
	// until the last operation it goes on checking the ledger.
	if !loadEnded {
		stopLoads()
	}
	var ledgerLoad *ledgerResult
	if ledgerEnded != nil {
		result := <-ledgerEnded
		ledgerLoad = &result
	}
	if writersEnded != nil {
		<-writersEnded
		// The last events are still on their way to the handler.
		if loadEnded && line.drain(ctx, pipelineDrain) != nil {
			abandoned, loadEnded = "the run was interrupted", false
		}
	}

	// The samples so far show the ledger as the service last checked it
	// before the load ended: what the last operations left, no sample has
	// seen. So one more is taken, after the service has had the time for
	// another check.
	failedSamples := seen.failed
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

	// The pipeline gets its last sample too, taken when it has nothing left
	// to carry, and is then judged and stopped.
	failedPipelineSamples, firstPipelineSampleError := seen.failedPipeline, seen.firstPipelineError
	var pipelineRun *pipelineResult
	if line != nil && loadEnded {
		last, err := line.sample(loadStarted)
		if err != nil {
			failedPipelineSamples++
			if firstPipelineSampleError == "" {
				firstPipelineSampleError = err.Error()
			}
			logger.Printf("the sample after the pipeline had drained failed: %v", err)
		} else {
			pipelineSamples = append(pipelineSamples, last)
		}
		result := line.result()
		pipelineRun = &result
	}
	if line != nil {
		line.stop()
	}
	service.halt()

	rep := report{
		Profile:          p.Name,
		StartedAt:        started,
		Duration:         p.Duration,
		Rate:             p.Rate,
		LedgerRate:       p.LedgerRate,
		PipelineRate:     p.PipelineRate,
		Host:             thisHost(),
		Failures:         []string{},
		Samples:          samples,
		PipelineSamples:  pipelineSamples,
		PgBouncerSamples: seen.pgbouncer,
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
	if failedPipelineSamples > 0 {
		fail("%d of %d samples of the pipeline failed, the first: %s; its log is %s",
			failedPipelineSamples, failedPipelineSamples+len(pipelineSamples), firstPipelineSampleError, pipelineLog)
	}
	if seen.failedPgBouncer > 0 {
		fail("%d of %d samples of PgBouncer failed, the first: %s",
			seen.failedPgBouncer, seen.failedPgBouncer+len(seen.pgbouncer), seen.firstPgBouncerError)
	}
	if !serviceDied && service.exitCode() != 0 {
		fail("the service did not stop cleanly within %s: %s; its log is %s",
			stopGrace, service.ending(), serviceLog)
	}
	if pipelineRun != nil {
		for _, failure := range pipelineRun.failures() {
			fail("%s", failure)
		}
	}

	if loadEnded {
		measured, err := readAndMeasure(p, summaryPath, samples, ledgerLoad)
		if err == nil && pipelineRun != nil {
			var pipelineMeasured pipelineOutcome
			pipelineMeasured, err = measurePipeline(p, *pipelineRun, pipelineSamples)
			measured.Pipeline = &pipelineMeasured
		}
		if err == nil && pools != nil {
			measured.PgBouncer, err = measurePgBouncer(seen.pgbouncer)
		}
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

// watched is what watch saw of a run.
type watched struct {
	// samples are those of the service, pipeline those of the pipeline,
	// pgbouncer those of the pools of PgBouncer; failed, failedPipeline and
	// failedPgBouncer count the samples that could not be taken.
	samples             []sample
	failed              int
	pipeline            []pipelineSample
	failedPipeline      int
	firstPipelineError  string
	pgbouncer           []pgbouncerSample
	failedPgBouncer     int
	firstPgBouncerError string
	// abandoned says why the run cannot go on; empty when k6 or the service
	// has exited.
	abandoned string
}

// watch samples the service, the pipeline when the run has one and the
// pools of PgBouncer when the run judges them, while k6 runs. It returns
// when k6 or the service has exited, with abandoned empty, or when the run
// cannot go on for another reason, with that reason. line is nil when the
// profile runs no pipeline, pools when it does not judge the waits in
// PgBouncer.
func watch(
	ctx context.Context, client *http.Client, cfg config, p profile,
	service, k6 *child, line *pipeline, pools []poolKey, loadStarted, serviceStarted time.Time, metricsURL string, logger *log.Logger,
) (seen watched) {
	ticker := time.NewTicker(cfg.SampleEvery)
	defer ticker.Stop()
	limit := time.NewTimer(time.Duration(p.Duration) + k6Slack)
	defer limit.Stop()

	takeOfService := func() {
		taken, err := takeSample(ctx, client, metricsURL, loadStarted, serviceStarted)
		if err != nil {
			seen.failed++
			logger.Printf("%s: sample failed: %v", time.Since(loadStarted).Round(time.Second), err)
			return
		}
		if len(seen.samples)%progressEvery == 0 {
			logger.Printf("%s: RSS %s MiB, %s goroutines, %s ledger violations, last ledger check %s s ago",
				taken.At.Round(time.Second), number(taken.RSSBytes/bytesInMiB), number(taken.Goroutines),
				number(taken.Violations), number(taken.ReconcileAge.Seconds()))
		}
		seen.samples = append(seen.samples, taken)
	}
	takeOfPipeline := func() {
		taken, err := line.sample(loadStarted)
		if err != nil {
			seen.failedPipeline++
			if seen.firstPipelineError == "" {
				seen.firstPipelineError = err.Error()
			}
			logger.Printf("%s: sample of the pipeline failed: %v", time.Since(loadStarted).Round(time.Second), err)
			return
		}
		if len(seen.pipeline)%progressEvery == 0 {
			logger.Printf("%s: pipeline: %s events wait in the outbox, the oldest for %s s, the consumer is %s behind; harness RSS %s MiB, %s goroutines",
				taken.At.Round(time.Second), number(taken.OutboxPending), number(taken.OutboxAge.Seconds()),
				number(taken.ConsumerLag), number(taken.RSSBytes/bytesInMiB), number(taken.Goroutines))
		}
		seen.pipeline = append(seen.pipeline, taken)
	}
	takeOfPgBouncer := func() {
		taken, err := takePgBouncerSample(ctx, cfg.StatsDSN, pools, loadStarted)
		if err != nil {
			seen.failedPgBouncer++
			if seen.firstPgBouncerError == "" {
				seen.firstPgBouncerError = err.Error()
			}
			logger.Printf("%s: sample of PgBouncer failed: %v", time.Since(loadStarted).Round(time.Second), err)
			return
		}
		seen.pgbouncer = append(seen.pgbouncer, taken)
	}
	take := func() {
		if ctx.Err() != nil {
			return
		}
		takeOfService()
		if line != nil {
			takeOfPipeline()
		}
		if pools != nil {
			takeOfPgBouncer()
		}
	}

	take()
	for {
		select {
		case <-ticker.C:
			take()
		case <-k6.exited:
			return seen
		case <-service.exited:
			// A crash: run finds the service gone and says so.
			return seen
		case <-limit.C:
			seen.abandoned = fmt.Sprintf("k6 was still running %s after the load should have ended", k6Slack)
			return seen
		case <-ctx.Done():
			seen.abandoned = "the run was interrupted"
			return seen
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
		At:             at,
		RSSBytes:       state.RSSBytes,
		Goroutines:     state.Goroutines,
		Violations:     state.Violations,
		ReconcileAge:   reconcileAge(time.Now(), state.LastReconcile, serviceStarted),
		PoolAcquired:   state.PoolAcquired,
		PoolMax:        state.PoolMax,
		WatchdogStalls: state.WatchdogStalls,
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

// The environment variables the connection strings come in, to the harness
// from make: that of the service, which the harness passes on to the
// service, its own and that of the console of PgBouncer.
const (
	serviceDSNVariable = "WALLET_POSTGRES_DSN"
	loadDSNVariable    = "WALLET_LOAD_POSTGRES_DSN"
	statsDSNVariable   = "PGBOUNCER_STATS_DSN"
)

// poolsToWatch returns the pools of PgBouncer the connection strings of the
// run lead to: the one of the service, and the one of the harness when the
// profile runs a load of its own.
func poolsToWatch(cfg config, p profile) ([]poolKey, error) {
	if cfg.StatsDSN == "" {
		return nil, fmt.Errorf("profile %s judges the waits in PgBouncer and %s is not set: `make load` takes it from .env", p.Name, statsDSNVariable)
	}
	var pools []poolKey
	for _, use := range []struct {
		dsn, variable string
	}{
		{cfg.ServiceDSN, serviceDSNVariable},
		{cfg.LoadDSN, loadDSNVariable},
	} {
		if use.dsn == "" || (use.variable == loadDSNVariable && p.LedgerRate == 0 && p.PipelineRate == 0) {
			continue
		}
		pool, err := expectedPool(use.dsn, use.variable)
		if err != nil {
			return nil, err
		}
		pools = append(pools, pool)
	}
	if len(pools) == 0 {
		return nil, fmt.Errorf("profile %s judges the waits in PgBouncer and no connection string of the run leads there", p.Name)
	}
	return pools, nil
}

// serviceEnv is the environment of the service: that of the harness without
// the connection strings the service has no use for, and with the service's
// own variables set. Of two values for one variable the later wins.
func serviceEnv(cfg config) []string {
	return append(withoutVariables(os.Environ(), loadDSNVariable, statsDSNVariable),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		serviceDSNVariable+"="+cfg.ServiceDSN,
		"WALLET_RECONCILE_INTERVAL="+cfg.ReconcileEvery.String(),
	)
}

// k6Env is the environment of k6: that of the harness without any of the
// connection strings. k6 only sends requests to the service, and a secret
// is not handed to a process that has no use for it.
func k6Env(environ []string) []string {
	return withoutVariables(environ, serviceDSNVariable, loadDSNVariable, statsDSNVariable)
}

// withoutVariables returns environ, a list of KEY=value strings, without
// the given variables, wherever and however often they are set.
func withoutVariables(environ []string, variables ...string) []string {
	kept := make([]string, 0, len(environ))
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		if !slices.Contains(variables, name) {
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
