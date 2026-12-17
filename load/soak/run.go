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
	// lineRemoveAfter and catalogSyncEvery are what line-service is told, the
	// values of .env.example: how long a closed market stays in the line
	// before its tombstones are written, and how often the catalog of
	// matches in Redis is synced. The harness waits by the same numbers, so
	// that its waits and the service agree whatever .env says.
	lineRemoveAfter  = 30 * time.Second
	catalogSyncEvery = time.Second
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
	// lineWait is how long the first odds of the feed have to become a line
	// the harness can place a bet against.
	lineWait = 30 * time.Second
)

// errInterrupted ends a wait of the harness when the run is interrupted: a
// run cut short is not judged.
var errInterrupted = errors.New("the run was interrupted")

// process is a program the harness starts: its name and the address it
// serves /healthz and /metrics on.
type process struct {
	name, addr string
}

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
	// LinePath and FeedPath are the binaries of line-service and
	// feed-simulator, LineAddr and FeedAddr the addresses they are started
	// on. A profile with a feed starts both.
	LinePath string
	LineAddr string
	FeedPath string
	FeedAddr string
	// LineRemoveAfter and CatalogSyncEvery are what line-service is told: how
	// long a closed market stays in the line, and how often the catalog in
	// Redis is synced. The harness waits by the same numbers at the end of a
	// run.
	LineRemoveAfter  time.Duration
	CatalogSyncEvery time.Duration
	// RedisAddr, RedisUser and RedisPoolSize are how the harness reaches the
	// shared Redis of the stand: the ACL user kept for the load, with the
	// share of the connections kept for it.
	RedisAddr     string
	RedisUser     string
	RedisPoolSize int
	// RedisKeys counts the keys of the server, which RedisUser may not list:
	// inside the container of Redis of the stand, as admin, when nil
	// (adminCount); the tests give the count of their own server.
	RedisKeys keyCounter
	// The connection strings come from the environment, not from flags: a
	// command line is printed by make and shown by ps.
	//
	// ServiceDSN and WorkerDSN are the two of wallet-service on the stand,
	// through PgBouncer, to its aliases wallet and wallet_worker: the
	// service is given them.
	ServiceDSN string
	WorkerDSN  string
	// WalletSettlementDSN is the third string of wallet-service, to its
	// alias wallet_settlement: the handlers of settlement.events.
	WalletSettlementDSN string
	// SettlementDSN is the one of settlement-service, through PgBouncer to
	// its alias settlement, under its own role: only it is given it.
	SettlementDSN string
	// LoadDSN is the one of the harness, through PgBouncer to an alias of
	// its own: it waits by it for the players of the run to reach the
	// service, and checks the bets of the run at its end, and cannot take
	// the connections of the service.
	LoadDSN string
	// StatsDSN is the one of the console of statistics of PgBouncer, where
	// the harness reads the waits of the pools.
	StatsDSN string
	// The passwords of Redis come from the environment for the same reason:
	// RedisPassword is the one of the user of the harness, which it keeps to
	// itself, and LineRedisPassword the one of line-service, which only the
	// service it starts is given.
	RedisPassword     string
	LineRedisPassword string
	// LineNamesTTL is LINE_NAMES_TTL of .env, which line-service is given:
	// without it the service would keep the names of the run thirty days,
	// its default, in the shared Redis of the stand (DEC-100174).
	LineNamesTTL string
	// KafkaBroker is the address of the Kafka of the stand: the service
	// reads and writes its topics there, and the harness publishes the
	// line and the players and reads the events of the bets.
	KafkaBroker string
	// BFFPath is the binary of BFF, BFFAddr the address of its API and
	// BFFAdminAddr the one of its /healthz and /metrics. A profile with bets
	// starts it, and every request of the scenario goes through it.
	BFFPath      string
	BFFAddr      string
	BFFAdminAddr string
	// KeycloakURL is the Keycloak of the stand, where a run makes the brand
	// and the users it signs in with.
	KeycloakURL string
	// The secrets of BFF come from the environment too: the secret of the
	// service account of the realm, which the harness keeps to itself, and
	// the password of the user of Redis of BFF and the key of the tickets,
	// which only BFF is given.
	KeycloakSecret   string
	BFFRedisPassword string
	TicketKey        string
	// RealtimePath is the binary of realtime-service, RealtimeAddr the
	// address of its WebSocket and RealtimeAdminAddr the one of its
	// /healthz and /metrics; RealtimeOrigins are the origins it allows. A
	// profile with bets starts it after BFF.
	RealtimePath      string
	RealtimeAddr      string
	RealtimeAdminAddr string
	RealtimeOrigins   string
	// SettlementPath is the binary of settlement-service, SettlementAddr the
	// address of its /healthz and /metrics. A profile with bets starts it
	// after wallet-service.
	SettlementPath string
	SettlementAddr string
	// PlayerPath is the binary of player-service, PlayerAddr the address of
	// its /healthz and /metrics and PlayerGRPCAddr the one of its gRPC API,
	// which BFF calls. A profile with bets starts it before BFF.
	PlayerPath     string
	PlayerAddr     string
	PlayerGRPCAddr string
	// PlayerDSN, PlayerMasterKey and PlayerIndexKey are the secrets of
	// player-service, its connection string and the two secrets of its keys:
	// only it is given them.
	PlayerDSN       string
	PlayerMasterKey string
	PlayerIndexKey  string
	// RealmAdminSecret is the secret of the service account BFF makes and
	// removes the logins of the players with: only BFF is given it.
	RealmAdminSecret string
	// RealmSigninSecret is the secret of the client BFF signs a player in
	// through, by its player_id; only BFF is given it.
	RealmSigninSecret string
	// RealmStaffSecret is the secret of the client the staff signs in to
	// the back-office through, which BFF needs to start; only BFF is given
	// it.
	RealmStaffSecret string
	// ComposeFile and EnvFile are those of the stand: the canary reads the
	// database of Keycloak in its container through docker compose.
	ComposeFile string
	EnvFile     string
	// CanaryDSN is the account of the stand, to PostgreSQL directly: the
	// canary copies every table with it at the end of a run.
	CanaryDSN string
	// SpansDir is where the Collector writes every span, which the canary
	// searches (deploy/compose/otel-collector.yaml).
	SpansDir string
	// NodePath runs the server of the site, SitePath, which a profile with
	// bets starts after BFF; SiteAddr is the address of its pages and
	// SiteAdminAddr of its /healthz and /metrics (MEC-WEB).
	NodePath      string
	SitePath      string
	SiteAddr      string
	SiteAdminAddr string
	// ProxyURL is web-proxy of the stand, which k6 asks the pages of the
	// site through and the end-to-end tests open them through.
	ProxyURL string
	// E2ECommand runs the end-to-end tests of the web layer, for a profile
	// that has them (`make e2e`): a command and its arguments.
	E2ECommand []string
	// WithoutSite skips the site and its budgets.
	WithoutSite bool
}

const withoutSiteNote = "The site did not run (SITE=off); its budgets were not judged."

// profileOf loads the profile, without the site if cfg says so. Validation
// runs first, so a soak must still set every site budget.
func profileOf(cfg config) (profile, error) {
	p, err := loadProfile(cfg.BudgetsPath, cfg.Profile)
	if err != nil {
		return p, err
	}
	// The site runs with the bets unless SITE=off. Under soak-ci it would
	// compete for CPU with a chain whose budgets were measured without it,
	// and none of its own budgets would be judged.
	if p.Name == soakCIProfile && !cfg.WithoutSite {
		return profile{}, fmt.Errorf("profile %s has no site budgets, yet the site runs with the bets: run it with SITE=off", p.Name)
	}
	if !cfg.WithoutSite {
		return p, nil
	}
	if p.EndToEnd || p.Demo {
		return profile{}, fmt.Errorf("profile %s runs the end-to-end tests or the demo, which need the site; SITE=off leaves it out", p.Name)
	}
	return p.withoutSite(), nil
}

// run does one load run: it starts the chain of the feed when the profile
// has one, then the service, drives it with k6 and, when the profile says
// so, with bets, samples everything it started, judges the result, writes
// the report and stops what it started. A demo profile runs demo instead.
//
// passed tells whether the run held its budgets. An error means there was no
// run to judge: the profile was refused, the stand is down or a service did
// not start.
func run(ctx context.Context, cfg config, logger *log.Logger) (passed bool, err error) {
	p, err := profileOf(cfg)
	if err != nil {
		return false, err
	}
	if p.Demo {
		ownGroups = true
		return true, demo(ctx, cfg, p, logger)
	}
	serviceURL, err := localURL(cfg.ServiceAddr)
	if err != nil {
		return false, err
	}
	placesBets := p.BetRate > 0
	// On macOS the memory of every process is judged by its footprint,
	// read apart from the samples for as long as the run lasts.
	if footprintMeasured {
		footprintCtx, stopFootprints := context.WithCancel(ctx)
		defer stopFootprints()
		go processFootprints.run(footprintCtx, readFootprint)
	}
	// The chain of the feed: feed-simulator and line-service. The rates of a
	// profile are all set or all zero, so a run that places bets has a feed.
	drivesChain := p.FeedRate > 0
	if placesBets {
		for _, needed := range []struct{ value, variable string }{
			{cfg.WorkerDSN, workerDSNVariable},
			{cfg.LoadDSN, loadDSNVariable},
			{cfg.WalletSettlementDSN, walletSettlementDSNVariable},
			{cfg.SettlementDSN, settlementDSNVariable},
		} {
			if needed.value == "" {
				return false, fmt.Errorf("profile %s places bets and %s is not set: `make load` takes it from .env", p.Name, needed.variable)
			}
		}
		if cfg.KafkaBroker == "" {
			return false, fmt.Errorf("profile %s places bets and the address of Kafka is not given: `make load` takes it from .env", p.Name)
		}
	}
	if drivesChain {
		for _, needed := range []struct{ value, variable string }{
			{cfg.LineRedisPassword, lineRedisPasswordVariable},
			{cfg.RedisPassword, redisPasswordVariable},
		} {
			if needed.value == "" {
				return false, fmt.Errorf("profile %s has a feed and %s is not set: `make load` takes it from .env", p.Name, needed.variable)
			}
		}
		if cfg.LineNamesTTL == "" {
			return false, fmt.Errorf("profile %s has a feed and %s is not set: line-service would keep the names of the run %s, its default, in the Redis of the stand; "+
				"add %s=6h to .env, as .env.example has it", p.Name, lineNamesTTLVariable, "thirty days", lineNamesTTLVariable)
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
	// A process left over from another run would be measured instead of the
	// one started here.
	starting := []process{{walletProcess, cfg.ServiceAddr}}
	if drivesChain {
		starting = append(starting, process{lineProcess, cfg.LineAddr}, process{feedProcess, cfg.FeedAddr})
	}
	for _, starts := range starting {
		url, err := localURL(starts.addr)
		if err != nil {
			return false, err
		}
		if answers(ctx, client, url+"/healthz") == nil {
			return false, fmt.Errorf("something already answers at %s: stop the %s running there", url, starts.name)
		}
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

	target := "GET /healthz"
	if placesBets {
		target = "the catalog through BFF"
	}
	logger.Printf("profile %s: %s at %d requests/s; %d bets/s, %d reads/s, %d updates of the feed/s and %d states of the players/s for %s",
		p.Name, target, p.Rate, p.BetRate, p.ReadRate, p.FeedRate, p.PlayerRate, time.Duration(p.Duration))

	// What the harness needs of the stand itself, before it starts anything:
	// its own pool of connections and its user of Redis. A password or an
	// address that is wrong is a refusal, not a run.
	var pool *pgxpool.Pool
	if placesBets {
		if pool, err = openPool(ctx, cfg.LoadDSN, loadPoolSize); err != nil {
			return false, err
		}
		defer pool.Close()
	}
	var redis *standRedis
	if drivesChain {
		if redis, err = openRedis(ctx, cfg); err != nil {
			return false, err
		}
		defer redis.close()
	}

	// The canary of the run: its marker, and where the spans of the run
	// start in the files of the Collector, before any service of the run
	// writes one.
	var canary *canaryRun
	if placesBets {
		token, err := newRunToken()
		if err != nil {
			return false, err
		}
		if canary, err = startCanary(token, cfg.SpansDir); err != nil {
			return false, err
		}
	}

	// line-service first: it reads its line back from line.odds, and the
	// harness reads the two topics from their ends before the feed starts,
	// so that it sees every message of the run.
	var chain *chainRun
	if drivesChain {
		if chain, err = startChain(ctx, cfg, p, client, redis, base, logger); err != nil {
			return false, err
		}
		defer chain.halt()
	}

	serviceStarted := time.Now()
	service, err := startChild(serviceLog, stopGrace, serviceEnv(cfg), cfg.ServicePath)
	if err != nil {
		return false, err
	}
	// From here on every way out of this function stops the service.
	defer service.halt()
	if err := waitReady(ctx, client, service, "the service", serviceURL+"/healthz", startTimeout); err != nil {
		return false, fmt.Errorf("%w; its log is %s", err, serviceLog)
	}
	logger.Printf("wallet-service is up on %s and %s, its log is %s", cfg.ServiceAddr, cfg.ServiceGRPCAddr, serviceLog)

	// What the bets need is made ready before the load starts, so that
	// they start together with the requests: the service open to bets, the
	// reader of the events, the players with their money, and a line with a
	// selection to bet on.
	var bets *betRun
	if placesBets {
		// The rates of a profile are all set or all zero, so the chain of
		// the feed is up by now and the line has a reader.
		bets, err = prepareBets(ctx, cfg, p, client, base, service, pool, chain, canary.token, serviceStarted, logger)
		if err != nil {
			return false, fmt.Errorf("%w; the log of the service is %s", err, serviceLog)
		}
		defer bets.close()
	}
	// settlement-service settles the bets: it runs with them, once the
	// service that applies its settlements takes bets, and the chain samples
	// it.
	var settlement *child
	settlementLog := base + "-settlement.log"
	if bets != nil {
		var metricsURL string
		if settlement, metricsURL, err = startSettlement(ctx, cfg, client, settlementLog, logger); err != nil {
			return false, err
		}
		defer settlement.halt()
		chain.settlementMetricsURL = metricsURL
	}
	// realtime-service once BFF runs: its clients are the players of the
	// run, with tickets of BFF.
	var rt *realtimeRun
	if bets != nil {
		if rt, err = startRealtime(ctx, cfg, client, base, bets, chain, bets.players, bets.probe, logger); err != nil {
			return false, err
		}
		defer rt.halt()
		rt.run()
	}
	// The site runs with BFF, which it reads its catalog and brands from,
	// and its samples are taken with those of the chain (MEC-WEB).
	var site *siteRun
	if bets != nil && !cfg.WithoutSite {
		if site, err = startSite(ctx, cfg, client, base, bets.bffURL, logger); err != nil {
			return false, err
		}
		defer site.child.halt()
		chain.siteMetricsURL = site.metricsURL
		chain.readProxyMemory = func(ctx context.Context) (float64, error) { return proxyMemory(ctx, cfg) }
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

	// With bets k6 asks BFF for the catalog, as users of the run; without,
	// it asks the service for /healthz.
	k6Base, environ := serviceURL, k6Env(os.Environ())
	if bets != nil {
		k6Base = bets.bffURL
		environ = append(environ, catalogUsersVariable+"="+catalogUsers(bets.realm, bets.catalogUsers), catalogBrandVariable+"="+bets.realm.brand)
	}
	k6, err := startChild(k6Log, stopGrace, environ, cfg.K6Path, k6Args(cfg, p, k6Base, summaryPath)...)
	if err != nil {
		return false, err
	}
	defer k6.halt()
	// k6 asks the pages of the site through web-proxy, for as long as the
	// load runs (load/site.js).
	var siteK6 *child
	siteK6Log, sitePagesPath := base+"-site-k6.log", base+"-site-k6.json"
	if p.SiteRate > 0 {
		if siteK6, err = startChild(siteK6Log, stopGrace, k6Env(os.Environ()), cfg.K6Path, siteK6Args(cfg, p, cfg.ProxyURL, sitePagesPath)...); err != nil {
			return false, err
		}
		defer siteK6.halt()
	}
	// The end-to-end tests run against the services of the run while its
	// load goes on (`make e2e`); the run waits for them before it stops
	// anything.
	var e2e *child
	e2eLog := base + "-e2e.log"
	if p.EndToEnd {
		if len(cfg.E2ECommand) == 0 {
			return false, errors.New("profile e2e runs the end-to-end tests and -e2e names no command")
		}
		// The tests reach the services through web-proxy only: none of the
		// secrets of the services is theirs.
		if e2e, err = startChild(e2eLog, stopGrace, withoutVariables(os.Environ(), secretVariables...), cfg.E2ECommand[0], cfg.E2ECommand[1:]...); err != nil {
			return false, err
		}
		defer e2e.halt()
		logger.Printf("the end-to-end tests run, their output is %s", e2eLog)
	}

	loadStarted := time.Now()
	if pools != nil {
		logger.Printf("the waits in PgBouncer are read from its console, the pools %s are watched", poolNames(pools))
	}
	seen := watch(ctx, client, cfg, p, service, k6, chain, pools, loadStarted, serviceStarted, serviceURL+"/metrics", logger)
	samples, abandoned := seen.samples, seen.abandoned
	e2eTimedOut := false
	if e2e != nil && abandoned == "" {
		select {
		case <-e2e.exited:
		case <-time.After(e2eTimeout - time.Since(loadStarted)):
			e2eTimedOut = true
			e2e.halt()
		case <-ctx.Done():
		}
	}
	if siteK6 != nil {
		select {
		case <-siteK6.exited:
		case <-time.After(hangAfter):
		case <-ctx.Done():
		}
	}
	// Nothing has asked the service to stop yet: if it is gone, it crashed.
	// This is checked here and not only inside watch, so that a crash in the
	// last moment of the load, when k6 exits too, is not missed.
	serviceDied := service.hasExited()
	switch {
	case ctx.Err() != nil:
		// An interrupt from the terminal reaches k6 and the service as well,
		// and either may have exited before the harness noticed the signal.
		// The reason is the interrupt, and a load cut short is not judged.
		abandoned = errInterrupted.Error()
	case serviceDied:
		abandoned = "the service exited during the run: " + service.ending()
	case bets != nil && bets.bff.hasExited():
		abandoned = "BFF exited during the run: " + bets.bff.ending()
	case bets != nil && bets.player.hasExited():
		abandoned = "player-service exited during the run: " + bets.player.ending()
	case rt != nil && rt.child.hasExited():
		abandoned = "realtime-service exited during the run: " + rt.child.ending()
	case settlement != nil && settlement.hasExited():
		abandoned = "settlement-service exited during the run: " + settlement.ending()
	case site != nil && site.child.hasExited():
		abandoned = "the site exited during the run: " + site.child.ending()
	}
	// The site stops with the load. It reads the catalog from BFF every
	// second, and every second of a client of BFF is a counter of its limit
	// in Redis (MEC-BFF); an expired counter stays counted by INFO keyspace
	// until Redis reclaims it, which among the names of the history takes
	// minutes. Left running, the site would add its counters to the keys the
	// run is judged by at its end (line_names_keys_end).
	siteCrashed := site != nil && site.child.hasExited()
	if site != nil {
		site.child.halt()
		chain.siteMetricsURL = ""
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
			abandoned, loadEnded = errInterrupted.Error(), false
		}
	}
	// The clients of realtime-service stop changing their topics and stay
	// connected; the events of the last bets reach them.
	if rt != nil {
		rt.stop()
		if loadEnded {
			rt.drain(ctx, bets.load.tally.acceptedByPlayers())
		}
	}

	// The samples so far show the ledger as the service last checked it
	// before the load ended: what the last bets left, no sample has seen.
	// So one more is taken, after the service has had the time for another
	// check.
	failedSamples := seen.failed
	if bets != nil && loadEnded {
		last, err := lastSample(ctx, client, checkWait(cfg.ReconcileEvery), loadStarted, serviceStarted, serviceURL+"/metrics", filepath.Base(cfg.ServicePath))
		switch {
		case ctx.Err() != nil:
			abandoned, loadEnded = errInterrupted.Error(), false
		case err != nil:
			failedSamples++
			logger.Printf("the sample after the bets failed: %v", err)
		default:
			samples = append(samples, last)
			if chain != nil {
				chain.take(ctx, client, loadStarted, logger)
			}
		}
	}

	// The bets are judged against the events and the database once the
	// load has ended; the service is stopped after the check, which reads
	// its database.
	var betsMeasured *betsOutcome
	var betFailures []string
	var playersMeasured *playerMeasured
	if bets != nil && loadEnded {
		measured, failures := bets.judge(ctx, !p.EndToEnd)
		betsMeasured, betFailures = &measured, failures
		// The versions the calls of /me caused, in player.events and in the
		// projection of wallet-service.
		players, err := bets.me.judge(ctx, bets.playerWatch, bets.pool)
		switch {
		case errors.Is(err, errInterrupted):
			abandoned, loadEnded = errInterrupted.Error(), false
		case err != nil:
			betFailures = append(betFailures, err.Error())
		default:
			playersMeasured = &players
		}
		// The check of the database is the work of the harness through
		// wallet_load, and it came after the last sample of watch: one more
		// sample of PgBouncer counts its transactions and its waits.
		if pools != nil && ctx.Err() == nil {
			seen.takeOfPgBouncer(ctx, cfg.StatsDSN, pools, loadStarted, logger)
		}
	}

	// The end of the chain: the feed stops and the line closes, empties and
	// is compared with its catalog. wallet-service is still running, so that
	// its copy of the line empties as well, and is stopped after it.
	if chain != nil && loadEnded {
		chain.finish(ctx, client, serviceURL+"/metrics", logger)
		if ctx.Err() != nil {
			abandoned, loadEnded = errInterrupted.Error(), false
		}
	}
	// The names of the history of the run, through BFF while it runs: a
	// feed comes with the bets, so BFF is up whenever the chain is.
	if chain != nil && bets != nil && loadEnded {
		chain.askNames(ctx, client, bets.bffURL, logger)
		if ctx.Err() != nil {
			abandoned, loadEnded = errInterrupted.Error(), false
		}
	}
	// The markets are closed now and their results out: every bet of the
	// run is settled by the latest version of its result, or voided. The
	// voids go through BFF, so this comes before it stops.
	var settled *settlementMeasured
	var settlementFailures []string
	if bets != nil && chain != nil && loadEnded {
		measured, err := bets.judgeSettlement(ctx, chain.watch.resultsSoFar)
		switch {
		case ctx.Err() != nil:
			abandoned, loadEnded = errInterrupted.Error(), false
		case err != nil:
			settlementFailures = append(settlementFailures, err.Error())
		default:
			settled = &measured
			settlementFailures = bets.voids.failures()
			if !p.EndToEnd {
				settlementFailures = append(measured.failures(), settlementFailures...)
			}
			logger.Printf("the settlement: %d bets settled, %d settled again, %d voided before and %d after their settlement; %d unsettled, %d with wrong money",
				measured.Settled, measured.Resettled, measured.VoidedBefore, measured.VoidedAfter, measured.UnsettledEnd, measured.MoneyMismatches)
		}
	}
	// The clients of realtime-service go, then twenty come back and the
	// service is stopped under them; their tickets come from BFF.
	if rt != nil && loadEnded {
		rt.finish(ctx, client, logger)
		if ctx.Err() != nil {
			abandoned, loadEnded = errInterrupted.Error(), false
		}
	}
	// BFF stops before the services it calls; settlement-service, which
	// calls nobody, with them.
	if bets != nil {
		bets.stopBFF()
	}
	// Nothing has asked player-service to stop yet: if it is gone, it
	// crashed.
	playerCrashed := bets != nil && bets.player != nil && bets.player.hasExited()
	if bets != nil && bets.player != nil {
		bets.player.halt()
	}
	// Nothing has asked settlement-service to stop yet: if it is gone, it
	// crashed.
	settlementCrashed := settlement != nil && settlement.hasExited()
	if settlement != nil {
		settlement.halt()
	}
	service.halt()
	if chain != nil {
		chain.halt()
	}

	// The canary comes last, once every service has stopped and written its
	// last line and span: what the run left is all there.
	var searched *canaryOutcome
	var canaryFailures []string
	if canary != nil && loadEnded {
		if !sleep(ctx, spansFlush) {
			abandoned, loadEnded = errInterrupted.Error(), false
		} else {
			logs, err := serviceLogs(base)
			if err != nil {
				canaryFailures = append(canaryFailures, err.Error())
			}
			outcome, failures := canary.search(ctx, canarySourcesOf(cfg, bets, logs))
			searched, canaryFailures = &outcome, append(canaryFailures, failures...)
			logger.Printf("the canary searched %d sources in %d forms and found %d hits; the Collector wrote %s MiB of spans during the run",
				len(outcome.Sources), outcome.Forms, outcome.Hits, number(float64(outcome.SpanBytesWritten)/bytesInMiB))
		}
	}

	rep := report{
		Profile:          p.Name,
		StartedAt:        started,
		Duration:         p.Duration,
		Rate:             p.Rate,
		BetRate:          p.BetRate,
		FeedRate:         p.FeedRate,
		Host:             thisHost(),
		Failures:         []string{},
		Samples:          samples,
		PgBouncerSamples: seen.pgbouncer,
	}
	if chain != nil {
		rep.ChainSamples = chain.samples
	}
	if cfg.WithoutSite {
		rep.Notes = append(rep.Notes, withoutSiteNote)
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
	if bets != nil {
		for _, failure := range bets.bffFailures() {
			fail("%s", failure)
		}
		switch {
		case playerCrashed && !strings.HasPrefix(abandoned, "player-service exited"):
			fail("player-service exited before the run asked it to stop: %s; its log is %s", bets.player.ending(), bets.playerLog)
		case bets.player != nil && !playerCrashed && bets.player.exitCode() != 0:
			fail("player-service did not stop cleanly within %s: %s; its log is %s", stopGrace, bets.player.ending(), bets.playerLog)
		}
		if loadEnded {
			for _, failure := range bets.me.playerFailures() {
				fail("%s", failure)
			}
		}
	}
	for _, failure := range canaryFailures {
		fail("%s", failure)
	}
	if chain != nil {
		if chain.failed > 0 {
			fail("%d of %d samples of the chain failed, the first: %s",
				chain.failed, chain.failed+len(chain.samples), chain.firstError)
		}
		for _, failure := range chain.failures {
			fail("%s", failure)
		}
	}
	for _, failure := range betFailures {
		fail("%s", failure)
	}
	switch {
	case settlementCrashed && !strings.HasPrefix(abandoned, "settlement-service exited"):
		fail("settlement-service exited before the run asked it to stop: %s; its log is %s", settlement.ending(), settlementLog)
	case settlement != nil && !settlementCrashed && settlement.exitCode() != 0:
		fail("settlement-service did not stop cleanly within %s: %s; its log is %s", stopGrace, settlement.ending(), settlementLog)
	}
	for _, failure := range settlementFailures {
		fail("%s", failure)
	}
	switch {
	case siteCrashed && !strings.HasPrefix(abandoned, "the site exited"):
		fail("the site exited before the run asked it to stop: %s; its log is %s", site.child.ending(), site.log)
	case site != nil && !siteCrashed && site.child.exitCode() != 0:
		fail("the site did not stop cleanly within %s: %s; its log is %s", stopGrace, site.child.ending(), site.log)
	}
	if siteK6 != nil && siteK6.exitCode() != 0 {
		fail("k6 of the pages of the site failed: %s; its log is %s", siteK6.ending(), siteK6Log)
	}
	switch {
	case e2eTimedOut:
		fail("the end-to-end tests did not end within %s; their output is %s", e2eTimeout, e2eLog)
	case e2e != nil && e2e.exitCode() != 0:
		fail("the end-to-end tests failed: %s; their output is %s", e2e.ending(), e2eLog)
	}
	if rt != nil && loadEnded {
		for _, failure := range rt.realtimeFailures(!p.EndToEnd) {
			fail("%s", failure)
		}
		// A run of the end-to-end tests does not judge the probes of
		// realtime-service; its report tells how they went.
		if p.EndToEnd {
			rep.Notes = append(rep.Notes, probeNotes(rt.realtimeFailures(true), rt.realtimeFailures(false))...)
		}
	}

	if loadEnded {
		var measuredChain *chainOutcome
		var chainSamples []chainSample
		if chain != nil {
			restore := time.Duration(0)
			if bets != nil {
				restore = bets.restore
			}
			measuredChain = chain.measured(p, window{from: loadStarted, to: loadStarted.Add(time.Duration(p.Duration))}, restore)
			chainSamples = chain.samples
		}
		var measuredRealtime *realtimeOutcome
		if rt != nil {
			measuredRealtime = rt.measured(chain.lineRecords, bets.load.tally.acceptedBets(), bets.load.tally.acceptedByPlayers())
			if measuredChain != nil {
				measuredChain.RestoreS[realtimeProcess] = rt.restore.Seconds()
			}
		}
		var measuredSettlement *settlementOutcome
		if settled != nil {
			measuredSettlement = &settlementOutcome{settlementMeasured: *settled}
		}
		measured, err := readAndMeasure(p, summaryPath, samples, betsMeasured, measuredChain, chainSamples, measuredRealtime, measuredSettlement)
		if err == nil && pools != nil {
			measured.PgBouncer, err = measurePgBouncer(seen.pgbouncer)
		}
		if err == nil && playersMeasured != nil {
			measured.Player = &playerOutcome{playerMeasured: *playersMeasured}
			err = measured.Player.fromSamples(chainSamples, time.Duration(p.Duration))
		}
		measured.Canary = searched
		if err == nil && site != nil {
			var pages *sitePages
			if siteK6 != nil {
				read, readErr := readSitePages(sitePagesPath)
				pages, err = &read, readErr
			}
			if err == nil {
				measured.Site, err = measureSite(chainSamples, time.Duration(p.Duration), pages)
			}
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
	stopWatch context.CancelFunc
	watchDone chan struct{}
	// restore is how long the service took to open to bets: from its start
	// to SERVING on its gRPC health service.
	restore time.Duration

	// player is the process of player-service, playerLog its log;
	// playerWatch reads player.events, me is the traffic of /me.
	player      *child
	playerLog   string
	playerWatch *playerWatch
	stopPlayers context.CancelFunc
	playersDone chan struct{}
	me          *meRun

	// realm has the brand and the users of the run in Keycloak, and keeps
	// their tokens fresh until stopRenew.
	realm      *realm
	stopRenew  context.CancelFunc
	renewDone  chan struct{}
	renewError error
	// bff is the process of BFF, bffURL its API and bffLog its log.
	bff    *child
	bffURL string
	bffLog string
	// catalogUsers are the users k6 asks for the catalog as.
	catalogUsers []string
	// players are the ids of the players the run publishes, the clients of
	// realtime-service; probe is the user its probes connect as.
	players []string
	probe   string
	// bffClient sends the requests of the scenario to BFF. It keeps a
	// connection for every request that may run at once, so that the
	// requests do not open a connection each.
	bffClient *http.Client
	// voids voids some bets of the run as a member of staff, from the start
	// of the bets until the settlement is judged.
	voids     *voids
	stopVoids context.CancelFunc
	voidsDone chan struct{}
}

// prepareBets waits for the service to take bets, makes the brand and the
// users of the run in Keycloak, starts player-service and BFF, begins to
// read the events, registers the players of the run with token as the
// marker of their personal data, gives them their money and waits for a
// line to place a bet against. pool is the harness's own pool of
// connections and chain the chain of the feed, which samples BFF and
// player-service from then on. On an error nothing is left open.
func prepareBets(ctx context.Context, cfg config, p profile, client *http.Client, base string, service *child, pool *pgxpool.Pool, chain *chainRun, token string, serviceStarted time.Time, logger *log.Logger) (prepared *betRun, err error) {
	b := &betRun{pool: pool, bffLog: base + "-bff.log", playerLog: base + "-player.log"}
	defer func() {
		if err != nil {
			b.close()
		}
	}()
	if b.conn, err = grpc.NewClient(cfg.ServiceGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials())); err != nil {
		return nil, fmt.Errorf("the gRPC client of the service: %w", err)
	}
	if err := waitServing(ctx, healthpb.NewHealthClient(b.conn), service); err != nil {
		return nil, err
	}
	b.restore = time.Since(serviceStarted)
	for _, needed := range []struct{ value, variable string }{
		{cfg.KeycloakSecret, keycloakSecretVariable},
		{cfg.BFFRedisPassword, bffRedisPasswordVariable},
		{cfg.TicketKey, ticketKeyVariable},
		{cfg.RealmAdminSecret, realmAdminSecretVariable},
		{cfg.RealmSigninSecret, realmSigninSecretVariable},
		{cfg.RealmStaffSecret, realmStaffSecretVariable},
		{cfg.PlayerDSN, playerDSNVariable},
		{cfg.PlayerMasterKey, playerMasterKeyVariable},
		{cfg.PlayerIndexKey, playerIndexKeyVariable},
		{cfg.CanaryDSN, canaryDSNVariable},
	} {
		if needed.value == "" {
			return nil, fmt.Errorf("profile %s places bets through BFF and %s is not set: `make load` takes it from .env", p.Name, needed.variable)
		}
	}

	// The brand of the run is an organization of the realm, and its users
	// are members of it: BFF takes the player from the sub of the token,
	// which is the user name, and the brand from its organization. Every
	// player who registers signs up through BFF, which makes its login, once
	// BFF runs, and signs in through BFF by its email (PR-100308): the
	// players of the bets, the erasers, the noisy one, the users k6 asks for
	// the catalog as and the probe of realtime-service. The harness makes the
	// other users here, each an opaque login of a UUID v7 and nothing
	// personal (PR-100303): two players who never register, so that the
	// service does not know them, a user who reads as support, a member of
	// staff of finance and an admin, who gives the brand its settings.
	b.realm = newRealm(cfg.KeycloakURL, cfg.KeycloakSecret, cfg.RealmSigninSecret, client)
	// Every token is renewed the first time at a point of its period the
	// seed of the run draws, so that the renewals of the users, who all sign
	// in here, come at a steady rate over the run (firstRenewal).
	b.realm.seedRenewals(chain.seed)
	name := "run-" + time.Now().UTC().Format("20060102t150405")
	users, err := b.realm.open(ctx, name, []userGroup{
		{count: strangerCount, path: playersGroup},
		{count: 1, path: supportsGroup},
		{count: 1, path: financesGroup},
		{count: 1, path: adminsGroup},
	})
	if err != nil {
		return nil, fmt.Errorf("the users of the run in Keycloak: %w", err)
	}
	strangers, support, finance, admin := users[0], users[1][0], users[2][0], users[3][0]
	var renewCtx context.Context
	renewCtx, b.stopRenew = context.WithCancel(context.Background())
	b.renewDone = make(chan struct{})
	go func() {
		defer close(b.renewDone)
		b.realm.renew(renewCtx, func(err error) {
			if b.renewError == nil {
				b.renewError = err
			}
		})
	}()
	logger.Printf("the brand %s of the run in Keycloak: %d users", b.realm.brand, len(b.realm.users))

	bffURL, err := localURL(cfg.BFFAddr)
	if err != nil {
		return nil, err
	}
	adminURL, err := localURL(cfg.BFFAdminAddr)
	if err != nil {
		return nil, err
	}
	// player-service before BFF, which calls it.
	var playerMetricsURL string
	if b.player, playerMetricsURL, err = startPlayer(ctx, cfg, client, b.playerLog, logger); err != nil {
		return nil, err
	}
	chain.playerMetricsURL = playerMetricsURL
	if b.bff, err = startChild(b.bffLog, stopGrace, bffEnv(cfg, p), cfg.BFFPath); err != nil {
		return nil, err
	}
	if err := waitReady(ctx, client, b.bff, bffProcess, adminURL+"/healthz", bffStartTimeout); err != nil {
		return nil, fmt.Errorf("%w; its log is %s", err, b.bffLog)
	}
	b.bffURL = bffURL
	chain.bffMetricsURL = adminURL + "/metrics"
	logger.Printf("BFF is up on %s, its log is %s", cfg.BFFAddr, b.bffLog)

	brand, err := uuid.Parse(b.realm.brand)
	if err != nil {
		return nil, fmt.Errorf("the organization of the run: %w", err)
	}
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
	// player.events from its ends, before the first registration.
	if b.playerWatch, err = startPlayerWatch(ctx, cfg.KafkaBroker, brand.String()); err != nil {
		return nil, err
	}
	var playersCtx context.Context
	playersCtx, b.stopPlayers = context.WithCancel(context.Background())
	b.playersDone = make(chan struct{})
	go func() {
		defer close(b.playersDone)
		b.playerWatch.run(playersCtx)
	}()

	b.bffClient = newBFFClient()
	api := &restWallet{url: bffURL, client: b.bffClient, realm: b.realm, support: support, finance: finance, admin: admin}
	// The brand of the run has settings, so that every bet and deposit of
	// the run reads the currency of its brand, as on a site (ADR-001).
	if err := setRunBrand(ctx, api, name); err != nil {
		return nil, err
	}
	tally := newBetTally()
	b.realm.renewThrough(bffURL, b.bffClient, tally)
	catalogCount := catalogUserCount(p.Rate)
	// The other players: the noisy one, the users of k6, the probe.
	b.me = newMeRun(bffURL, b.bffClient, b.realm, brand, token, name, tally, 1+catalogCount+1)
	if err := b.me.signUp(ctx); err != nil {
		return nil, fmt.Errorf("sign the players of the run up: %w", err)
	}
	b.players = b.me.playerIDs()
	others := b.me.otherIDs()
	noisy := others[0]
	b.catalogUsers, b.probe = others[1:1+catalogCount], others[1+catalogCount]
	access := &probes{url: bffURL, client: b.bffClient, realm: b.realm, support: support, noisy: noisy}
	b.load = newBetLoad(api, brand, chain.watch, uuids(b.players), uuids(strangers))
	b.load.tally = tally
	b.load.wallet, b.load.probes, b.load.me, b.load.pool = api, access, b.me, b.pool
	if err := b.load.seed(ctx); err != nil {
		return nil, fmt.Errorf("seed the players of the run: %w", err)
	}
	if err := waitForPlayers(ctx, b.pool, brand, b.me.registered()); err != nil {
		return nil, err
	}
	// A bet needs a selection to be placed on: the first odds of the feed
	// have to have become a line by now.
	if err := b.load.line.waitForTheLine(ctx, lineWait); err != nil {
		return nil, err
	}
	b.voids = &voids{api: api, brand: brand.String(), tally: b.load.tally, events: b.events}
	var voidsCtx context.Context
	voidsCtx, b.stopVoids = context.WithCancel(context.Background())
	b.voidsDone = make(chan struct{})
	go func() {
		defer close(b.voidsDone)
		b.voids.run(voidsCtx)
	}()
	logger.Printf("the bets of the brand %s: %d selections of the line, %d players in %v",
		brand, chain.watch.selections(), playerCount, scenarioCurrencies)
	return b, nil
}

// runBrandSettings are the settings of the brand of a run: every currency of
// the scenario, enabled, with two decimals and the bounds of the
// configuration of the stand, 1 to 1000, so that a bet of the scenario is
// answered as without them and a stake out of the bounds still gets
// LIMIT_EXCEEDED. The domain is that of the organization of the run.
func runBrandSettings(name string) *walletv1.Brand {
	brand := &walletv1.Brand{
		Name: name, Domain: name + ".test", Region: "EU", Locale: "en-IE", Theme: "nord",
		Operator: "Load run", License: "Load run", AcceptHigherOdds: true,
	}
	for i, currency := range scenarioCurrencies {
		brand.Currencies = append(brand.Currencies, &walletv1.BrandCurrency{
			Currency: currency, Decimals: 2, StakeMin: "1", StakeMax: "1000", Enabled: true, IsDefault: i == 0,
		})
	}
	return brand
}

// setRunBrand gives the brand of the run its settings through PUT
// /admin/brand, version 0, as its admin, and reads them back as support.
func setRunBrand(ctx context.Context, api *restWallet, name string) error {
	callCtx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	written, err := api.UpdateBrand(callCtx, &walletv1.UpdateBrandRequest{Brand: runBrandSettings(name), Version: 0})
	if err != nil {
		return fmt.Errorf("the settings of the brand of the run: %w", err)
	}
	read, err := api.GetBrand(callCtx, &walletv1.GetBrandRequest{})
	if err != nil {
		return fmt.Errorf("the settings of the brand of the run, read back: %w", err)
	}
	if written.GetBrand().GetVersion() != 1 || read.GetBrand().GetVersion() != 1 || len(read.GetBrand().GetCurrencies()) != len(scenarioCurrencies) {
		return fmt.Errorf("the settings of the brand of the run are %v, want version 1 with the %d currencies of the scenario", read.GetBrand(), len(scenarioCurrencies))
	}
	return nil
}

// stopVoiding stops the voids; it may be called more than once.
func (b *betRun) stopVoiding() {
	if b.stopVoids != nil {
		b.stopVoids()
		<-b.voidsDone
		b.stopVoids = nil
	}
}

// uuids reads the ids of the users of the run: Keycloak makes them UUIDs.
func uuids(ids []string) []uuid.UUID {
	parsed := make([]uuid.UUID, len(ids))
	for i, id := range ids {
		parsed[i] = uuid.MustParse(id)
	}
	return parsed
}

// stopBFF stops BFF; the run judges how it stopped.
func (b *betRun) stopBFF() {
	if b.bff != nil {
		b.bff.halt()
	}
}

// bffFailures are the reasons BFF and the realm fail the run: BFF that did
// not stop cleanly, a token that could not be renewed.
func (b *betRun) bffFailures() []string {
	var failures []string
	if b.bff != nil && !b.bff.hasExited() {
		b.bff.halt()
	}
	if b.bff != nil && b.bff.exitCode() != 0 {
		failures = append(failures, fmt.Sprintf("BFF did not stop cleanly within %s: %s; its log is %s", stopGrace, b.bff.ending(), b.bffLog))
	}
	if b.stopRenew != nil {
		b.stopRenew()
		<-b.renewDone
	}
	if b.renewError != nil {
		failures = append(failures, b.renewError.Error())
	}
	return failures
}

// judge measures the bets once the load and the events have ended, and
// checks the database. coverage also fails the run for every rule of the
// scenario no bet reached; a run of the end-to-end tests is too light and
// short to reach them all, and judges the money only.
func (b *betRun) judge(ctx context.Context, coverage bool) (betsOutcome, []string) {
	accepted := b.load.tally.acceptedBets()
	violations, first, err := checkBets(ctx, b.pool, b.load.brand, accepted)
	if err != nil {
		return b.load.outcome(b.events.judge(accepted, b.load.tally.depositCount())), []string{err.Error()}
	}
	b.load.tally.violations(violations, first)
	measured := b.load.outcome(b.events.judge(accepted, b.load.tally.depositCount()))
	if !coverage {
		return measured, nil
	}
	return measured, measured.failures()
}

// close stops what prepareBets started; what it did not get to is skipped.
// The pool of connections is not its own and stays open: the run opened it
// and closes it. The users and the brand of the run leave the realm.
func (b *betRun) close() {
	b.stopVoiding()
	if b.bffClient != nil {
		b.bffClient.CloseIdleConnections()
	}
	b.stopBFF()
	if b.stopRenew != nil {
		b.stopRenew()
		<-b.renewDone
		b.stopRenew = nil
	}
	if b.realm != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := b.realm.close(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "load: the users of the run were not all removed from Keycloak: %v\n", err)
		}
	}
	if b.stopWatch != nil {
		b.stopWatch()
		<-b.watchDone
	}
	if b.events != nil {
		b.events.stop()
	}
	if b.stopPlayers != nil {
		b.stopPlayers()
		<-b.playersDone
		b.stopPlayers = nil
	}
	if b.playerWatch != nil {
		b.playerWatch.stop()
	}
	if b.player != nil {
		b.player.halt()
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

// watch samples the service, the chain of the feed when the run has one, and
// the pools of PgBouncer when the run judges them, while k6 runs. It returns
// when k6 or the service has exited, with abandoned empty, or when the run
// cannot go on for another reason, with that reason. chain is nil when the
// profile has no feed, pools when it does not judge the waits in PgBouncer.
func watch(
	ctx context.Context, client *http.Client, cfg config, p profile,
	service, k6 *child, chain *chainRun, pools []poolKey, loadStarted, serviceStarted time.Time, metricsURL string, logger *log.Logger,
) (seen watched) {
	ticker := time.NewTicker(cfg.SampleEvery)
	defer ticker.Stop()
	limit := time.NewTimer(time.Duration(p.Duration) + k6Slack)
	defer limit.Stop()

	takeOfService := func() *sample {
		taken, err := takeSample(ctx, client, metricsURL, filepath.Base(cfg.ServicePath), loadStarted, serviceStarted)
		if err != nil {
			seen.failed++
			logger.Printf("%s: sample failed: %v", time.Since(loadStarted).Round(time.Second), err)
			return nil
		}
		seen.samples = append(seen.samples, taken)
		return &seen.samples[len(seen.samples)-1]
	}
	take := func() {
		if ctx.Err() != nil {
			return
		}
		// One progress line in progressEvery samples, counted before this
		// one is taken.
		show := len(seen.samples)%progressEvery == 0
		ofService := takeOfService()
		var ofChain *chainSample
		if chain != nil {
			ofChain = chain.take(ctx, client, loadStarted, logger)
		}
		if show && ofService != nil {
			logger.Print(progress(*ofService, ofChain))
		}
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
			seen.abandoned = errInterrupted.Error()
			return seen
		}
	}
}

// progress is the line the harness prints while the load runs: what the
// service shows, and what the chain of the feed shows when there is one.
func progress(service sample, chain *chainSample) string {
	line := fmt.Sprintf("%s: RSS %s MiB, %s goroutines, %s ledger violations, last ledger check %s s ago, outbox %s waiting for %s s, line %s s behind, %s selections",
		service.At.Round(time.Second), number(service.RSSBytes/bytesInMiB), number(service.Goroutines),
		number(service.Violations), number(service.ReconcileAge.Seconds()),
		number(service.OutboxPending), number(service.OutboxAge.Seconds()), number(service.ProjectionLag.Seconds()),
		number(service.LineSelections))
	if chain == nil {
		return line
	}
	return line + fmt.Sprintf("; line-service: RSS %s MiB, %s goroutines, %s selections, %s messages behind, catalog %s s old; feed-simulator: RSS %s MiB, %s goroutines; Redis %s MiB",
		number(chain.Line.RSSBytes/bytesInMiB), number(chain.Line.Goroutines), number(chain.Line.Selections),
		number(chain.Line.ConsumerLag), number(chain.CatalogAge.Seconds()),
		number(chain.Feed.RSSBytes/bytesInMiB), number(chain.Feed.Goroutines),
		number(chain.RedisUsedMemoryBytes/bytesInMiB))
}

// takeSample reads the state of the service now.
func takeSample(ctx context.Context, client *http.Client, metricsURL, program string, loadStarted, serviceStarted time.Time) (sample, error) {
	at := time.Since(loadStarted)
	state, err := scrape(ctx, client, metricsURL)
	if err != nil {
		return sample{}, err
	}
	return sample{
		At:             at,
		RSSBytes:       state.RSSBytes,
		FootprintBytes: processFootprints.of(program),
		HeapInuseBytes: state.HeapInuseBytes,
		Goroutines:     state.Goroutines,
		Violations:     state.Violations,
		ReconcileAge:   reconcileAge(time.Now(), state.LastReconcile, serviceStarted),
		Pools:          state.Pools,
		WatchdogStalls: state.WatchdogStalls,
		OutboxPending:  state.OutboxPending,
		OutboxAge:      seconds(state.OutboxAge),
		ConsumerLag:    state.ConsumerLag,
		SettlementLag:  state.SettlementLag,
		ProjectionLag:  seconds(state.ProjectionLag),
		LineSelections: state.LineSelections,
		DeadLetters:    state.DeadLetters,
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
func lastSample(ctx context.Context, client *http.Client, wait time.Duration, loadStarted, serviceStarted time.Time, metricsURL, program string) (sample, error) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return sample{}, ctx.Err()
	}
	return takeSample(ctx, client, metricsURL, program, loadStarted, serviceStarted)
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

// waitReady returns nil once the process answers its /healthz with 200.
// name is what it is called in an error: line-service answers 503 until it
// has read its line back, so it is given more time than the others.
func waitReady(ctx context.Context, client *http.Client, started *child, name, healthzURL string, limit time.Duration) error {
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()

	for {
		if answers(ctx, client, healthzURL) == nil {
			return nil
		}
		select {
		case <-retry.C:
		case <-started.exited:
			return fmt.Errorf("%s exited before it answered /healthz: %s", name, started.ending())
		case <-deadline.C:
			return fmt.Errorf("%s did not answer /healthz within %s", name, limit)
		case <-ctx.Done():
			return fmt.Errorf("interrupted while %s was starting", name)
		}
	}
}

// readAndMeasure reads the summary k6 has written and turns it, with the
// samples, the bets and the chain, into the outcome of the run.
func readAndMeasure(p profile, summaryPath string, samples []sample, bets *betsOutcome, chain *chainOutcome, chainSamples []chainSample, realtime *realtimeOutcome, settlement *settlementOutcome) (outcome, error) {
	data, err := os.ReadFile(summaryPath)
	if err != nil {
		return outcome{}, fmt.Errorf("read the summary of k6: %w", err)
	}
	var summary k6Summary
	if err := json.Unmarshal(data, &summary); err != nil {
		return outcome{}, fmt.Errorf("summary of k6 in %s: %w", summaryPath, err)
	}
	return measure(p, summary, samples, bets, chain, chainSamples, realtime, settlement)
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

// The environment variables the secrets of a run come in, to the harness
// from make: the connection strings — the two of the service, which the
// harness passes on to the service, its own and that of the console of
// PgBouncer — and the two passwords of Redis, that of line-service and that
// of the user of the harness.
const (
	serviceDSNVariable        = "WALLET_POSTGRES_DSN"
	workerDSNVariable         = "WALLET_WORKER_POSTGRES_DSN"
	loadDSNVariable           = "WALLET_LOAD_POSTGRES_DSN"
	statsDSNVariable          = "PGBOUNCER_STATS_DSN"
	lineRedisPasswordVariable = "LINE_REDIS_PASSWORD"
	redisPasswordVariable     = "LINE_LOAD_REDIS_PASSWORD"
	// lineNamesTTLVariable is no secret: it is how long the names of the
	// history a run writes stay in the shared Redis of the stand.
	lineNamesTTLVariable = "LINE_NAMES_TTL"
)

// secretVariables are all of them: a process is given the ones it needs and
// never another.
var secretVariables = []string{
	serviceDSNVariable, workerDSNVariable, walletSettlementDSNVariable, loadDSNVariable, statsDSNVariable,
	settlementDSNVariable, playerDSNVariable, canaryDSNVariable,
	lineRedisPasswordVariable, redisPasswordVariable,
	keycloakSecretVariable, bffRedisPasswordVariable, ticketKeyVariable, realmAdminSecretVariable, realmSigninSecretVariable,
	realmStaffSecretVariable, playerMasterKeyVariable, playerIndexKeyVariable,
}

// poolsToWatch returns the pools of PgBouncer the connection strings of the
// run lead to: the two of the service, and, when the profile places bets,
// the third of the service, the one of settlement-service and the one of the
// harness. Two strings that lead to one pool watch it once.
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
		{cfg.WalletSettlementDSN, walletSettlementDSNVariable},
		{cfg.SettlementDSN, settlementDSNVariable},
		{cfg.PlayerDSN, playerDSNVariable},
		{cfg.LoadDSN, loadDSNVariable},
	} {
		withBets := use.variable == loadDSNVariable || use.variable == walletSettlementDSNVariable ||
			use.variable == settlementDSNVariable || use.variable == playerDSNVariable
		if use.dsn == "" || (withBets && p.BetRate == 0) {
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
// the connection strings the service has no use for and without either
// password of Redis, which it does not touch, and with the service's own
// variables set. Of two values for one variable the later wins.
func serviceEnv(cfg config) []string {
	env := append(withoutVariables(os.Environ(), secretVariables...),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"WALLET_GRPC_ADDR="+cfg.ServiceGRPCAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+serviceShutdown.String(),
		serviceDSNVariable+"="+cfg.ServiceDSN,
		workerDSNVariable+"="+cfg.WorkerDSN,
		walletSettlementDSNVariable+"="+cfg.WalletSettlementDSN,
		"WALLET_RECONCILE_INTERVAL="+cfg.ReconcileEvery.String(),
	)
	if cfg.KafkaBroker != "" {
		env = append(env, "WALLET_KAFKA_BROKERS="+cfg.KafkaBroker)
	}
	return env
}

// k6Env is the environment of k6: that of the harness without any of the
// connection strings and without either password of Redis. k6 only sends
// requests to the service, and a secret is not handed to a process that has
// no use for it.
func k6Env(environ []string) []string {
	return withoutVariables(environ, secretVariables...)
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

// k6Args is the command line of k6: baseURL is the service without bets,
// BFF with them, through which k6 signs its users in. The users and their
// brand reach it in its environment.
func k6Args(cfg config, p profile, baseURL, summaryPath string) []string {
	return []string{
		"run",
		// No progress bar: the output goes to a file.
		"--quiet",
		// k6 otherwise sends usage statistics to its vendor.
		"--no-usage-report",
		"--env", "BASE_URL=" + baseURL,
		"--env", "RATE=" + strconv.Itoa(p.Rate),
		"--env", "DURATION=" + time.Duration(p.Duration).String(),
		"--env", "HANG_TIMEOUT=" + hangAfter.String(),
		"--env", "SUMMARY=" + summaryPath,
		cfg.ScriptPath,
	}
}
