package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

const (
	// reconcileEvery is how often the service checks its ledger under the
	// load: far more often than its default minute, so that a five-minute
	// run has dozens of checks and not five.
	reconcileEvery = 5 * time.Second
	// lineRemoveAfter and catalogSyncEvery are what line-service is told,
	// as in .env.example: how long a closed market stays in the line before
	// its tombstones are written, and how often the Redis catalog is
	// synced. The harness waits by the same numbers, so that its waits and
	// the service agree whatever .env says.
	lineRemoveAfter  = 30 * time.Second
	catalogSyncEvery = time.Second
)

// profileOf loads the profile, without the site if cfg says so. Validation
// runs first, so a soak must still set every site budget.
func profileOf(cfg chain.Config) (profile.Profile, error) {
	p, err := profile.Load(cfg.BudgetsPath, cfg.Profile)
	if err != nil {
		return p, err
	}
	// The site runs with the bets unless SITE=off. Under soak-ci it would
	// compete for CPU with a chain whose budgets were measured without it,
	// and none of its own budgets would be judged.
	if p.Name == profile.SoakCIProfile && !cfg.WithoutSite {
		return profile.Profile{}, fmt.Errorf("profile %s has no site budgets, yet the site runs with the bets: run it with SITE=off", p.Name)
	}
	if !cfg.WithoutSite {
		return p, nil
	}
	if p.EndToEnd || p.Demo {
		return profile.Profile{}, fmt.Errorf("profile %s runs the end-to-end tests or the demo, which need the site; SITE=off leaves it out", p.Name)
	}
	return p.WithoutSite(), nil
}

// run does one load run: it prepares the stand, starts the services, warms
// the site up, starts the load, samples them while the load lasts, checks
// how the run ended, then measures and judges it and writes the report.
// Whatever happens, it stops what it started. A demo profile runs demo
// instead.
//
// passed tells whether the run held its budgets. An error means there was
// no run to judge: the profile was refused, the stand is down, a service
// did not start or the site failed its warm-up.
func run(ctx context.Context, cfg chain.Config, logger *log.Logger) (passed bool, err error) {
	p, err := profileOf(cfg)
	if err != nil {
		return false, err
	}
	if p.Demo {
		cfg.OwnGroups = true
		return true, demo(ctx, cfg, p, logger)
	}
	r, err := newRunner(cfg, p, logger)
	if err != nil {
		return false, err
	}
	defer r.cleanUp()
	if err := r.prepare(ctx); err != nil {
		return false, err
	}
	if err := r.start(ctx); err != nil {
		return false, err
	}
	if err := r.warmUpSite(ctx); err != nil {
		return false, err
	}
	if err := r.startLoad(ctx); err != nil {
		return false, err
	}
	r.drive(ctx)
	r.finish(ctx)
	r.searchCanary(ctx)
	return r.writeReport()
}
