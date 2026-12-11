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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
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
	// ServiceGRPCAddr is the address the gRPC API of the service is started
	// on: the harness places its bets there.
	ServiceGRPCAddr string
	// The connection strings come from the environment, not from flags: a
	// command line is printed by make and shown by ps.
	//
	// ServiceDSN and WorkerDSN are the two of wallet-service on the stand,
	// through PgBouncer, to its aliases wallet and wallet_worker: the
	// service is given them.
	ServiceDSN string
	WorkerDSN  string
	// LoadDSN is the one of the harness, through PgBouncer to an alias of
	// its own: it waits by it for the players of the run to reach the
	// service, and checks the bets of the run at its end, and cannot take
	// the connections of the service.
	LoadDSN string
	// StatsDSN is the one of the console of statistics of PgBouncer, where
	// the harness reads the waits of the pools.
	StatsDSN string
	// KafkaBroker is the address of the Kafka of the stand: the service
	// reads and writes its topics there, and the harness publishes the
	// line and the players and reads the events of the bets.
	KafkaBroker string
}

// run does one load run: it starts the service, drives it with k6 and, when
// the profile says so, with bets, samples it, judges the result, writes the
// report and stops everything it started.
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
	placesBets := p.BetRate > 0
	if placesBets {
		for _, needed := range []struct{ value, variable string }{
			{cfg.WorkerDSN, workerDSNVariable},
			{cfg.LoadDSN, loadDSNVariable},
		} {
			if needed.value == "" {
				return false, fmt.Errorf("profile %s places bets and %s is not set: `make load` takes it from .env", p.Name, needed.variable)
			}
		}
		if cfg.KafkaBroker == "" {
			return false, fmt.Errorf("profile %s places bets and the address of Kafka is not given: `make load` takes it from .env", p.Name)
		}
	}
	// The pools of PgBouncer whose waits are judged: nil when the profile
	// does not judge them.
	var pools []poolKey
	if p.Budgets.PgBouncerWaitWorstMs != nil || p.Budgets.PgBouncerWaitPerXactMs != nil {
		if pools, err = poolsToWatch(cfg, p); err != nil {
			return false, err
		}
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

	logger.Printf("profile %s: GET /healthz at %d requests/s; %d bets/s, %d reads/s, %d states of the line/s and %d of the players/s for %s",
		p.Name, p.Rate, p.BetRate, p.ReadRate, p.LineRate, p.PlayerRate, time.Duration(p.Duration))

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
	logger.Printf("wallet-service is up on %s and %s, its log is %s", cfg.ServiceAddr, cfg.ServiceGRPCAddr, serviceLog)

	// What the bets need is made ready before the load starts, so that
	// they start together with the requests: the service open to bets, the
	// pool of the harness, the reader of the events, the line and the
	// players with their money.
	var bets *betRun
	if placesBets {
		bets, err = prepareBets(ctx, cfg, service, logger)
		if err != nil {
			return false, fmt.Errorf("%w; the log of the service is %s", err, serviceLog)
		}
		defer bets.close()
	}

	loadCtx, stopLoads := context.WithCancel(ctx)
	var betsEnded chan struct{}
	if bets != nil {
		betsEnded = make(chan struct{})
		defer func() { <-betsEnded }()
		go func() {
			defer close(betsEnded)
			bets.load.run(loadCtx, p, time.Duration(p.Duration))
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
	seen := watch(ctx, client, cfg, p, service, k6, pools, loadStarted, serviceStarted, serviceURL+"/metrics", logger)
	samples, abandoned := seen.samples, seen.abandoned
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

	// The bets end with the requests: they were started first and run for
	// the same time. A run that was cut short stops them where they are.
	if !loadEnded {
		stopLoads()
	}
	if betsEnded != nil {
		<-betsEnded
		// The events of the last bets are still on their way.
		if loadEnded && bets.events.drain(ctx, bets.load.tally.acceptedBets(), bets.load.tally.depositCount()) != nil {
			abandoned, loadEnded = "the run was interrupted", false
		}
	}

	// The samples so far show the ledger as the service last checked it
	// before the load ended: what the last bets left, no sample has seen.
	// So one more is taken, after the service has had the time for another
	// check.
	failedSamples := seen.failed
	if bets != nil && loadEnded {
		last, err := lastSample(ctx, client, checkWait(cfg.ReconcileEvery), loadStarted, serviceStarted, serviceURL+"/metrics")
		switch {
		case ctx.Err() != nil:
			abandoned, loadEnded = "the run was interrupted", false
		case err != nil:
			failedSamples++
			logger.Printf("the sample after the bets failed: %v", err)
		default:
			samples = append(samples, last)
		}
	}

	// The bets are judged against the events and the database once the
	// load has ended; the service is stopped after the check, which reads
	// its database.
	var betsMeasured *betsOutcome
	var betFailures []string
	if bets != nil && loadEnded {
		measured, failures := bets.judge(ctx)
		betsMeasured, betFailures = &measured, failures
		// The check of the database is the work of the harness through
		// wallet_load, and it came after the last sample of watch: one more
		// sample of PgBouncer counts its transactions and its waits.
		if pools != nil && ctx.Err() == nil {
			seen.takeOfPgBouncer(ctx, cfg.StatsDSN, pools, loadStarted, logger)
		}
	}
	service.halt()

	rep := report{
		Profile:          p.Name,
		StartedAt:        started,
		Duration:         p.Duration,
		Rate:             p.Rate,
		BetRate:          p.BetRate,
		Host:             thisHost(),
		Failures:         []string{},
		Samples:          samples,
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
	if seen.failedPgBouncer > 0 {
		fail("%d of %d samples of PgBouncer failed, the first: %s",
			seen.failedPgBouncer, seen.failedPgBouncer+len(seen.pgbouncer), seen.firstPgBouncerError)
	}
	if !serviceDied && service.exitCode() != 0 {
		fail("the service did not stop cleanly within %s: %s; its log is %s",
			stopGrace, service.ending(), serviceLog)
	}
	for _, failure := range betFailures {
		fail("%s", failure)
	}

	if loadEnded {
		measured, err := readAndMeasure(p, summaryPath, samples, betsMeasured)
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

// betRun is what the bets of a run work with.
type betRun struct {
	load      *betLoad
	events    *eventWatch
	pool      *pgxpool.Pool
	conn      *grpc.ClientConn
	publisher *kafkax.Producer
	stopWatch context.CancelFunc
	watchDone chan struct{}
}

// prepareBets connects the harness to the database, waits for the service
// to take bets, connects to it and to Kafka, begins to read the events, and
// seeds the line and the players of the run. On an error nothing is left
// open.
func prepareBets(ctx context.Context, cfg config, service *child, logger *log.Logger) (prepared *betRun, err error) {
	b := &betRun{}
	defer func() {
		if err != nil {
			b.close()
		}
	}()
	if b.pool, err = openPool(ctx, cfg.LoadDSN, loadPoolSize); err != nil {
		return nil, err
	}
	if b.conn, err = grpc.NewClient(cfg.ServiceGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
		return nil, fmt.Errorf("the gRPC client of the service: %w", err)
	}
	if err := waitServing(ctx, healthpb.NewHealthClient(b.conn), service); err != nil {
		return nil, err
	}
	if b.publisher, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: []string{cfg.KafkaBroker}}); err != nil {
		return nil, err
	}
	brand := uuid.New()
	if b.events, err = startEventWatch(ctx, cfg.KafkaBroker, brand.String()); err != nil {
		return nil, err
	}
	var watchCtx context.Context
	watchCtx, b.stopWatch = context.WithCancel(context.Background())
	b.watchDone = make(chan struct{})
	go func() {
		defer close(b.watchDone)
		b.events.run(watchCtx)
	}()

	b.load = newBetLoad(walletv1.NewWalletServiceClient(b.conn), b.publisher, brand)
	if err := b.load.seed(ctx); err != nil {
		return nil, fmt.Errorf("seed the line and the players of the run: %w", err)
	}
	if err := waitForPlayers(ctx, b.pool, brand, playerCount); err != nil {
		return nil, err
	}
	logger.Printf("the bets of the brand %s: %d selections, %d players in %v", brand, selectionCount, playerCount, scenarioCurrencies)
	return b, nil
}

// judge measures the bets once the load and the events have ended, and
// checks the database.
func (b *betRun) judge(ctx context.Context) (betsOutcome, []string) {
	accepted := b.load.tally.acceptedBets()
	violations, first, err := checkBets(ctx, b.pool, b.load.brand, accepted)
	if err != nil {
		return b.load.outcome(b.events.judge(accepted, b.load.tally.depositCount())), []string{err.Error()}
	}
	b.load.tally.violations(violations, first)
	measured := b.load.outcome(b.events.judge(accepted, b.load.tally.depositCount()))
	return measured, measured.failures()
}

// close stops what prepareBets started; what it did not get to is skipped.
func (b *betRun) close() {
	if b.stopWatch != nil {
		b.stopWatch()
		<-b.watchDone
	}
	if b.events != nil {
		b.events.stop()
	}
	if b.publisher != nil {
		b.publisher.Close()
	}
	if b.pool != nil {
		b.pool.Close()
	}
	if b.conn != nil {
		_ = b.conn.Close()
	}
}

// loadPoolSize is the size of the pool of the harness: it waits for the
// players and checks the bets, one query at a time.
const loadPoolSize = 2

// openPool connects the harness to the database of the stand with a pool of
// the given size, and returns once the database has answered. The pool goes
// through the alias of PgBouncer kept for the harness
// (deploy/compose/pgbouncer/pgbouncer.ini).
func openPool(ctx context.Context, dsn string, size int32) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return nil, errors.New(loadDSNVariable + " is not a connection string of PostgreSQL")
	}
	config.MaxConns = size
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create the pool of the harness: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("the database of the stand does not answer: %w", err)
	}
	return pool, nil
}

// waitServing returns nil once the health service of the service says it
// takes bets: it has read the line of the stand.
func waitServing(ctx context.Context, health healthpb.HealthClient, service *child) error {
	limit := time.NewTimer(startTimeout)
	defer limit.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()
	for {
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		response, err := health.Check(checkCtx, &healthpb.HealthCheckRequest{Service: walletv1.WalletService_ServiceDesc.ServiceName})
		cancel()
		if err == nil && response.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			return nil
		}
		select {
		case <-retry.C:
		case <-service.exited:
			return fmt.Errorf("the service exited before it took bets: %s", service.ending())
		case <-limit.C:
			return fmt.Errorf("the service did not take bets within %s: its gRPC health says %s", startTimeout, response.GetStatus())
		case <-ctx.Done():
			return errors.New("interrupted while the service was starting")
		}
	}
}

// watched is what watch saw of a run.
type watched struct {
	// samples are those of the service, pgbouncer those of the pools of
	// PgBouncer; failed and failedPgBouncer count the samples that could
	// not be taken.
	samples             []sample
	failed              int
	pgbouncer           []pgbouncerSample
	failedPgBouncer     int
	firstPgBouncerError string
	// abandoned says why the run cannot go on; empty when k6 or the service
	// has exited.
	abandoned string
}

// takeOfPgBouncer takes a sample of the pools of PgBouncer, or counts it
// failed.
func (seen *watched) takeOfPgBouncer(ctx context.Context, statsDSN string, pools []poolKey, loadStarted time.Time, logger *log.Logger) {
	taken, err := takePgBouncerSample(ctx, statsDSN, pools, loadStarted)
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

// watch samples the service, and the pools of PgBouncer when the run
// judges them, while k6 runs. It returns when k6 or the service has exited,
// with abandoned empty, or when the run cannot go on for another reason,
// with that reason. pools is nil when the profile does not judge the waits
// in PgBouncer.
func watch(
	ctx context.Context, client *http.Client, cfg config, p profile,
	service, k6 *child, pools []poolKey, loadStarted, serviceStarted time.Time, metricsURL string, logger *log.Logger,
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
			logger.Printf("%s: RSS %s MiB, %s goroutines, %s ledger violations, last ledger check %s s ago, outbox %s waiting for %s s, line %s s behind",
				taken.At.Round(time.Second), number(taken.RSSBytes/bytesInMiB), number(taken.Goroutines),
				number(taken.Violations), number(taken.ReconcileAge.Seconds()),
				number(taken.OutboxPending), number(taken.OutboxAge.Seconds()), number(taken.ProjectionLag.Seconds()))
		}
		seen.samples = append(seen.samples, taken)
	}
	take := func() {
		if ctx.Err() != nil {
			return
		}
		takeOfService()
		if pools != nil {
			seen.takeOfPgBouncer(ctx, cfg.StatsDSN, pools, loadStarted, logger)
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
		Pools:          state.Pools,
		WatchdogStalls: state.WatchdogStalls,
		OutboxPending:  state.OutboxPending,
		OutboxAge:      seconds(state.OutboxAge),
		ConsumerLag:    state.ConsumerLag,
		ProjectionLag:  seconds(state.ProjectionLag),
	}, nil
}

// seconds turns a gauge in seconds into a duration.
func seconds(value float64) time.Duration {
	return time.Duration(value * float64(time.Second))
}

// checkWait is how long after the last bet the service has surely checked
// the ledger again: the interval between two checks, and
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
// samples and the bets, into the outcome of the run.
func readAndMeasure(p profile, summaryPath string, samples []sample, bets *betsOutcome) (outcome, error) {
	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return outcome{}, fmt.Errorf("read the summary of k6: %w", err)
	}
	var summary k6Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return outcome{}, fmt.Errorf("summary of k6 in %s: %w", summaryPath, err)
	}
	return measure(p, summary, samples, bets)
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
// from make: the two of the service, which the harness passes on to the
// service, its own and that of the console of PgBouncer.
const (
	serviceDSNVariable = "WALLET_POSTGRES_DSN"
	workerDSNVariable  = "WALLET_WORKER_POSTGRES_DSN"
	loadDSNVariable    = "WALLET_LOAD_POSTGRES_DSN"
	statsDSNVariable   = "PGBOUNCER_STATS_DSN"
)

// poolsToWatch returns the pools of PgBouncer the connection strings of the
// run lead to: the two of the service, and the one of the harness when the
// profile places bets. Two strings that lead to one pool watch it once.
func poolsToWatch(cfg config, p profile) ([]poolKey, error) {
	if cfg.StatsDSN == "" {
		return nil, fmt.Errorf("profile %s judges the waits in PgBouncer and %s is not set: `make load` takes it from .env", p.Name, statsDSNVariable)
	}
	var pools []poolKey
	for _, use := range []struct {
		dsn, variable string
	}{
		{cfg.ServiceDSN, serviceDSNVariable},
		{cfg.WorkerDSN, workerDSNVariable},
		{cfg.LoadDSN, loadDSNVariable},
	} {
		if use.dsn == "" || (use.variable == loadDSNVariable && p.BetRate == 0) {
			continue
		}
		pool, err := expectedPool(use.dsn, use.variable)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(pools, pool) {
			pools = append(pools, pool)
		}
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
	env := append(withoutVariables(os.Environ(), loadDSNVariable, statsDSNVariable),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"WALLET_GRPC_ADDR="+cfg.ServiceGRPCAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		serviceDSNVariable+"="+cfg.ServiceDSN,
		workerDSNVariable+"="+cfg.WorkerDSN,
		"WALLET_RECONCILE_INTERVAL="+cfg.ReconcileEvery.String(),
	)
	if cfg.KafkaBroker != "" {
		env = append(env, "WALLET_KAFKA_BROKERS="+cfg.KafkaBroker)
	}
	return env
}

// k6Env is the environment of k6: that of the harness without any of the
// connection strings. k6 only sends requests to the service, and a secret
// is not handed to a process that has no use for it.
func k6Env(environ []string) []string {
	return withoutVariables(environ, serviceDSNVariable, workerDSNVariable, loadDSNVariable, statsDSNVariable)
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
