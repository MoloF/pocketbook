package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// runner is one measured run as it goes through its steps. A nil process
// is one the profile does not start.
type runner struct {
	cfg    chain.Config
	p      profile.Profile
	logger *log.Logger
	client *http.Client

	placesBets  bool
	drivesChain bool
	serviceURL  string
	// pools are the PgBouncer pools whose waits are judged; nil when the
	// profile judges none.
	pools   []measure.PoolKey
	started time.Time
	files   runFiles
	// slack is how long k6 may run past its length: k6Slack, which a test
	// shortens so as not to wait a minute for a k6 that hangs.
	slack time.Duration

	pool   *pgxpool.Pool
	redis  *measure.Redis
	canary *canary.Canary

	feed           *chain.Run
	serviceStarted time.Time
	service        *chain.Child
	bets           *load.Bets
	settlement     *chain.Child
	realtime       *load.Realtime
	site           *chain.Site
	keycloak       *measure.KeycloakWatch
	stopLoads      context.CancelFunc
	betsEnded      chan struct{}
	k6             *chain.Child
	siteK6         *chain.Child
	e2e            *chain.Child

	loadStarted time.Time
	seen        watched
	end         ending
	found       findings

	// cleanups undo what the steps set up, last first, as defers would.
	cleanups []func()
}

// runFiles are the files a run writes, each named after the report.
type runFiles struct {
	base          string
	serviceLog    string
	k6Log         string
	summary       string
	settlementLog string
	siteK6Log     string
	sitePages     string
	warmupLog     string
	warmupPages   string
	e2eLog        string
}

// ending is how the load ended and what exited on its own on the way.
type ending struct {
	// abandoned says why the run could not go on; empty when it could.
	abandoned         string
	loadEnded         bool
	serviceDied       bool
	siteCrashed       bool
	playerCrashed     bool
	settlementCrashed bool
	e2eTimedOut       bool
}

// findings are what the end of the run measured beside the samples, and
// what failed it beyond its budgets.
type findings struct {
	samples            []measure.Sample
	failedSamples      int
	bets               *measure.BetsOutcome
	betFailures        []string
	players            *measure.PlayerMeasured
	settled            *measure.SettlementMeasured
	settlementFailures []string
	canary             *canary.Outcome
	canaryFailures     []string
}

func newRunner(cfg chain.Config, p profile.Profile, logger *log.Logger) (*runner, error) {
	serviceURL, err := chain.LocalURL(cfg.ServiceAddr)
	if err != nil {
		return nil, err
	}
	return &runner{
		cfg: cfg, p: p, logger: logger, serviceURL: serviceURL, slack: k6Slack,
		placesBets: p.BetRate > 0,
		// The rates of a profile are all set or all zero, so a run that
		// places bets has a feed.
		drivesChain: p.FeedRate > 0,
	}, nil
}

// later registers undo to run when the run ends.
func (r *runner) later(undo func()) {
	r.cleanups = append(r.cleanups, undo)
}

// cleanUp stops and closes what the steps left, last first. Each undo is a
// defer of its own, so a panic in one still runs the others.
func (r *runner) cleanUp() {
	for _, undo := range r.cleanups {
		defer undo()
	}
}

// interrupt marks the run cut short by a signal: a load cut short is not
// judged.
func (r *runner) interrupt() {
	r.end.abandoned, r.end.loadEnded = harness.ErrInterrupted.Error(), false
}

func (r *runner) length() time.Duration {
	return time.Duration(r.p.Duration)
}
