package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/pkg/pgpool"
)

// prepare checks what the profile needs and the stand, then opens what the
// harness itself uses there. A wrong password or address is a refusal, not
// a run.
func (r *runner) prepare(ctx context.Context) error {
	r.watchFootprints(ctx)
	if err := r.checkEnv(); err != nil {
		return err
	}
	if err := r.choosePools(); err != nil {
		return err
	}
	r.client = harness.NewClient()
	r.later(r.client.CloseIdleConnections)
	if err := r.checkStand(ctx); err != nil {
		return err
	}
	if err := r.nameFiles(); err != nil {
		return err
	}
	r.logProfile()
	return r.openStand(ctx)
}

// watchFootprints reads every process's footprint apart from the samples
// for as long as the run lasts: on macOS memory is judged by it.
func (r *runner) watchFootprints(ctx context.Context) {
	if !measure.FootprintMeasured {
		return
	}
	footprintCtx, stopFootprints := context.WithCancel(ctx)
	r.later(stopFootprints)
	go measure.ProcessFootprints.Run(footprintCtx, measure.ReadFootprint)
}

// checkEnv refuses a profile whose connection strings and passwords
// `make load` did not pass.
func (r *runner) checkEnv() error {
	cfg, name := r.cfg, r.p.Name
	if r.placesBets {
		for _, needed := range []struct{ value, variable string }{
			{cfg.WorkerDSN, chain.WorkerDSNVariable},
			{cfg.LoadDSN, chain.LoadDSNVariable},
			{cfg.WalletSettlementDSN, chain.WalletSettlementDSNVariable},
			{cfg.SettlementDSN, chain.SettlementDSNVariable},
		} {
			if needed.value == "" {
				return fmt.Errorf("profile %s places bets and %s is not set: `make load` takes it from .env", name, needed.variable)
			}
		}
		if cfg.KafkaBroker == "" {
			return fmt.Errorf("profile %s places bets and the address of Kafka is not given: `make load` takes it from .env", name)
		}
	}
	if !r.drivesChain {
		return nil
	}
	for _, needed := range []struct{ value, variable string }{
		{cfg.LineRedisPassword, chain.LineRedisPasswordVariable},
		{cfg.RedisPassword, measure.RedisPasswordVariable},
	} {
		if needed.value == "" {
			return fmt.Errorf("profile %s has a feed and %s is not set: `make load` takes it from .env", name, needed.variable)
		}
	}
	if cfg.LineNamesTTL == "" {
		return fmt.Errorf("profile %s has a feed and %s is not set: line-service would keep the names of the run %s, its default, in the Redis of the stand; "+
			"add %s=6h to .env, as .env.example has it", name, chain.LineNamesTTLVariable, "thirty days", chain.LineNamesTTLVariable)
	}
	return nil
}

// choosePools picks the PgBouncer pools to watch when the profile judges
// their waits.
func (r *runner) choosePools() error {
	budgets := r.p.Budgets
	if budgets.PgBouncerWaitWorstMs == nil && budgets.PgBouncerWaitPerXactMs == nil {
		return nil
	}
	pools, err := chain.PoolsToWatch(r.cfg, r.p)
	r.pools = pools
	return err
}

// checkStand refuses to run without the stand's Collector, or beside a
// process left over from another run, which would be measured instead.
func (r *runner) checkStand(ctx context.Context) error {
	if err := harness.Answers(ctx, r.client, r.cfg.CollectorHealthURL); err != nil {
		return fmt.Errorf("the stand is not up, run `make up` first: its Collector does not answer: %w", err)
	}
	starting := []struct{ name, addr string }{{measure.WalletProcess, r.cfg.ServiceAddr}}
	if r.drivesChain {
		starting = append(starting,
			struct{ name, addr string }{measure.LineProcess, r.cfg.LineAddr},
			struct{ name, addr string }{measure.FeedProcess, r.cfg.FeedAddr})
	}
	for _, starts := range starting {
		url, err := chain.LocalURL(starts.addr)
		if err != nil {
			return err
		}
		if harness.Answers(ctx, r.client, url+"/healthz") == nil {
			return fmt.Errorf("something already answers at %s: stop the %s running there", url, starts.name)
		}
	}
	return nil
}

// nameFiles names the run's report and logs after the profile and the
// start.
func (r *runner) nameFiles() error {
	if err := os.MkdirAll(r.cfg.ReportsDir, 0o750); err != nil {
		return fmt.Errorf("create the reports directory: %w", err)
	}
	r.started = time.Now().UTC()
	base := filepath.Join(r.cfg.ReportsDir, r.p.Name+"-"+r.started.Format("20060102T150405Z"))
	// k6 resolves a relative path against its own working directory.
	summary, err := filepath.Abs(base + "-k6.json")
	if err != nil {
		return err
	}
	r.files = runFiles{
		base: base, serviceLog: base + "-wallet.log", k6Log: base + "-k6.log", summary: summary,
		settlementLog: base + "-settlement.log", siteK6Log: base + "-site-k6.log", sitePages: base + "-site-k6.json",
		warmupLog: base + "-site-warmup-k6.log", warmupPages: base + "-site-warmup-k6.json",
		e2eLog: base + "-e2e.log",
	}
	return nil
}

func (r *runner) logProfile() {
	p := r.p
	target := "GET /healthz"
	if r.placesBets {
		target = "the catalog through BFF"
	}
	r.logger.Printf("profile %s: %s at %d requests/s; %d bets/s, %d reads/s, %d updates of the feed/s and %d states of the players/s for %s",
		p.Name, target, p.Rate, p.BetRate, p.ReadRate, p.FeedRate, p.PlayerRate, r.length())
}

// openStand opens the harness's own pool and Redis user and starts the
// canary before any service of the run writes a span.
func (r *runner) openStand(ctx context.Context) error {
	var err error
	if r.placesBets {
		// The pool goes through the PgBouncer alias kept for the harness
		// (deploy/compose/pgbouncer/pgbouncer.ini).
		if r.pool, err = pgpool.Open(ctx, pgpool.Config{DSN: r.cfg.LoadDSN, Variable: chain.LoadDSNVariable, MaxConns: load.PoolSize}); err != nil {
			return err
		}
		r.later(r.pool.Close)
	}
	if r.drivesChain {
		if r.redis, err = measure.OpenRedis(ctx, r.cfg.Redis()); err != nil {
			return err
		}
		r.later(r.redis.Close)
	}
	if !r.placesBets {
		return nil
	}
	token, err := canary.NewToken()
	if err != nil {
		return err
	}
	r.canary, err = canary.Start(token, r.cfg.SpansDir)
	return err
}
