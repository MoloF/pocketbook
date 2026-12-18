package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// start starts the run's services in the order they depend on each other:
// the feed chain, wallet-service, the bets with BFF and player-service,
// settlement-service, realtime-service and the site.
func (r *runner) start(ctx context.Context) error {
	if err := r.startFeed(ctx); err != nil {
		return err
	}
	if err := r.startService(ctx); err != nil {
		return err
	}
	if !r.placesBets {
		return nil
	}
	if err := r.prepareBets(ctx); err != nil {
		return err
	}
	if err := r.startSettlement(ctx); err != nil {
		return err
	}
	if err := r.startRealtime(ctx); err != nil {
		return err
	}
	return r.startSite(ctx)
}

// startFeed starts line-service first: it reads its line back from
// line.odds, and the harness reads both topics from their ends before the
// feed starts, so that it sees every message of the run.
func (r *runner) startFeed(ctx context.Context) error {
	if !r.drivesChain {
		return nil
	}
	feed, err := chain.Start(ctx, r.cfg, r.p, r.client, r.redis, r.files.base, r.logger)
	if err != nil {
		return err
	}
	r.feed = feed
	r.later(feed.Halt)
	return nil
}

func (r *runner) startService(ctx context.Context) error {
	r.serviceStarted = time.Now()
	service, err := chain.StartChild(r.files.serviceLog, chain.StopGrace, r.cfg.OwnGroups, chain.ServiceEnv(r.cfg), r.cfg.ServicePath)
	if err != nil {
		return err
	}
	r.service = service
	r.later(service.Halt)
	if err := chain.WaitReady(ctx, r.client, service, "the service", r.serviceURL+"/healthz", chain.StartTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, r.files.serviceLog)
	}
	r.logger.Printf("wallet-service is up on %s and %s, its log is %s", r.cfg.ServiceAddr, r.cfg.ServiceGRPCAddr, r.files.serviceLog)
	return nil
}

// prepareBets makes what the bets need ready before the load starts, so
// that they start together with the requests: the service open to bets,
// the events reader, the players with their money, and a line to bet on.
func (r *runner) prepareBets(ctx context.Context) error {
	bets, err := load.PrepareBets(ctx, r.cfg, r.p, r.client, r.files.base, r.service, r.pool, r.feed, r.canary.Token, r.serviceStarted, r.logger)
	if err != nil {
		return fmt.Errorf("%w; the log of the service is %s", err, r.files.serviceLog)
	}
	r.bets = bets
	r.later(bets.Close)
	return nil
}

// startSettlement starts settlement-service once the service that applies
// its settlements takes bets; the chain samples it from then on.
func (r *runner) startSettlement(ctx context.Context) error {
	settlement, metricsURL, err := chain.StartSettlement(ctx, r.cfg, r.client, r.files.settlementLog, r.logger)
	if err != nil {
		return err
	}
	r.settlement = settlement
	r.later(settlement.Halt)
	r.feed.SampleSettlement(metricsURL)
	return nil
}

// startRealtime starts realtime-service once BFF runs: its clients are the
// run's players, with BFF tickets.
func (r *runner) startRealtime(ctx context.Context) error {
	rt, err := load.StartRealtime(ctx, r.cfg, r.client, r.files.base, r.bets, r.feed, r.bets.Players, r.bets.Probe, r.logger)
	if err != nil {
		return err
	}
	r.realtime = rt
	r.later(rt.Halt)
	rt.Run()
	return nil
}

// startSite starts the site with BFF, which it reads its catalog and brands
// from; its samples are taken with the chain's.
func (r *runner) startSite(ctx context.Context) error {
	if r.cfg.WithoutSite {
		return nil
	}
	site, err := chain.StartSite(ctx, r.cfg, r.client, r.files.base, r.bets.BFFURL, r.logger)
	if err != nil {
		return err
	}
	r.site = site
	r.later(site.Child.Halt)
	r.feed.SampleSite(site.MetricsURL, func(ctx context.Context) (float64, error) {
		return measure.ProxyMemory(ctx, r.cfg.ComposeFile, r.cfg.EnvFile)
	})
	return nil
}

// warmUpSite has k6 ask the site's pages at the page rate for the profile's
// warm-up, before the load starts. Those pages are not the load's: their
// summary is read only for the pages that failed, and one failed page, like
// a k6 that failed, leaves no run to judge.
func (r *runner) warmUpSite(ctx context.Context) error {
	warmup := time.Duration(r.p.SiteWarmup)
	if warmup <= 0 {
		return nil
	}
	k6, err := chain.StartChild(r.files.warmupLog, chain.StopGrace, r.cfg.OwnGroups, load.K6Env(os.Environ()), r.cfg.K6Path,
		load.SiteK6Args(r.cfg, r.p, r.cfg.ProxyURL, r.files.warmupPages, warmup)...)
	if err != nil {
		return err
	}
	r.later(k6.Halt)
	r.logger.Printf("k6 warms the site up at %d pages/s for %s, its log is %s", r.p.SiteRate, warmup, r.files.warmupLog)
	limit := time.NewTimer(warmup + r.slack)
	defer limit.Stop()
	select {
	case <-k6.Exited():
	case <-r.site.Child.Exited():
		return fmt.Errorf("the site exited during its warm-up: %s; its log is %s", r.site.Child.Ending(), r.site.Log)
	case <-limit.C:
		return fmt.Errorf("k6 was still warming the site up %s after the warm-up should have ended; its log is %s", r.slack, r.files.warmupLog)
	case <-ctx.Done():
		return fmt.Errorf("%w while k6 warmed the site up", harness.ErrInterrupted)
	}
	if k6.ExitCode() != 0 {
		return fmt.Errorf("k6 failed to warm the site up: %s; its log is %s", k6.Ending(), r.files.warmupLog)
	}
	pages, err := measure.ReadSitePages(r.files.warmupPages)
	if err != nil {
		return fmt.Errorf("warm up the site: %w; k6's log is %s", err, r.files.warmupLog)
	}
	if pages.ServerErrs > 0 {
		return fmt.Errorf("the site answered %s of the %s pages of its warm-up with a 5xx or no answer; its log is %s, k6's %s",
			measure.Format(pages.ServerErrs), measure.Format(pages.Pages), r.site.Log, r.files.warmupLog)
	}
	r.logger.Printf("the site is warmed up: %s pages, time to the first byte p99 %s ms", measure.Format(pages.Pages), measure.Format(pages.TTFBMs.P99))
	return nil
}

// startLoad starts what loads the run: the bets, k6 on the catalog or
// /healthz, k6 on the site's pages and the end-to-end tests.
func (r *runner) startLoad(ctx context.Context) error {
	loadCtx, stopLoads := context.WithCancel(ctx)
	r.stopLoads = stopLoads
	if r.bets != nil {
		// Keycloak signs the players in and renews their tokens: its
		// container is read beside the chain samples while the load runs.
		r.keycloak = measure.WatchKeycloak(loadCtx, r.cfg.ComposeFile, r.cfg.EnvFile, r.logger)
		r.feed.SampleKeycloak(r.keycloak)
		r.placeBets(loadCtx)
	}
	r.later(stopLoads)
	if err := r.startK6(); err != nil {
		return err
	}
	if err := r.startSiteK6(); err != nil {
		return err
	}
	return r.startE2E()
}

// placeBets runs the bets until loadCtx ends; the run waits for them before
// it lets go of anything they use.
func (r *runner) placeBets(loadCtx context.Context) {
	ended := make(chan struct{})
	r.betsEnded = ended
	r.later(func() { <-ended })
	go func() {
		defer close(ended)
		r.bets.Run(loadCtx, r.p, r.length())
	}()
}

// startK6 starts k6: with bets it asks BFF for the catalog as the run's
// users; without, it asks the service for /healthz.
func (r *runner) startK6() error {
	base, environ := r.serviceURL, load.K6Env(os.Environ())
	if r.bets != nil {
		base = r.bets.BFFURL
		environ = append(environ, load.CatalogUsersVariable+"="+r.bets.CatalogUsers(), load.CatalogBrandVariable+"="+r.bets.Brand())
	}
	k6, err := chain.StartChild(r.files.k6Log, chain.StopGrace, r.cfg.OwnGroups, environ, r.cfg.K6Path, load.K6Args(r.cfg, r.p, base, r.files.summary)...)
	if err != nil {
		return err
	}
	r.k6 = k6
	r.later(k6.Halt)
	return nil
}

// startSiteK6 has k6 ask the site's pages through web-proxy for as long as
// the load runs (load/site.js).
func (r *runner) startSiteK6() error {
	if r.p.SiteRate <= 0 {
		return nil
	}
	siteK6, err := chain.StartChild(r.files.siteK6Log, chain.StopGrace, r.cfg.OwnGroups, load.K6Env(os.Environ()), r.cfg.K6Path,
		load.SiteK6Args(r.cfg, r.p, r.cfg.ProxyURL, r.files.sitePages, r.length())...)
	if err != nil {
		return err
	}
	r.siteK6 = siteK6
	r.later(siteK6.Halt)
	return nil
}

// startE2E runs the end-to-end tests against the run's services while the
// load goes on (`make e2e`). They reach the services through web-proxy
// only, so none of the services' secrets is theirs.
func (r *runner) startE2E() error {
	if !r.p.EndToEnd {
		return nil
	}
	command := r.cfg.E2ECommand
	if len(command) == 0 {
		return errors.New("profile e2e runs the end-to-end tests and -e2e names no command")
	}
	environ := chain.WithoutVariables(os.Environ(), chain.SecretVariables...)
	e2e, err := chain.StartChild(r.files.e2eLog, chain.StopGrace, r.cfg.OwnGroups, environ, command[0], command[1:]...)
	if err != nil {
		return err
	}
	r.e2e = e2e
	r.later(e2e.Halt)
	r.logger.Printf("the end-to-end tests run, their output is %s", r.files.e2eLog)
	return nil
}
