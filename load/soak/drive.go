package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

const (
	// k6Slack is the time k6 may take on top of its run, the load's or the
	// site's warm-up: to start, to let the last requests end and to write its
	// summary.
	k6Slack = time.Minute
	// progressEvery: one sample in this many is printed.
	progressEvery = 6
	// e2eTimeout is the longest the end-to-end tests may run: above
	// Playwright's globalTimeout, 15 minutes, so that Playwright reports its
	// own timeout first, and within the web-e2e job's 45 minutes.
	e2eTimeout = 17 * time.Minute
)

// watched is what the samples saw while the load ran.
type watched struct {
	samples             []measure.Sample
	failed              int
	pgbouncer           []measure.PgBouncerSample
	failedPgBouncer     int
	firstPgBouncerError string
	// abandoned says why the run cannot go on; empty when k6 or the service
	// has exited.
	abandoned string
}

// drive samples the run while the load lasts, then notes how the load
// ended and stops the site and k6.
func (r *runner) drive(ctx context.Context) {
	r.loadStarted = time.Now()
	if r.pools != nil {
		r.logger.Printf("the waits in PgBouncer are read from its console, the pools %s are watched", measure.PoolNames(r.pools))
	}
	r.seen = r.watch(ctx)
	r.found.samples, r.end.abandoned = r.seen.samples, r.seen.abandoned
	r.waitForE2E(ctx)
	r.waitForSiteK6(ctx)
	r.noteExits(ctx)
	r.stopSite()
	r.k6.Halt()
	r.end.loadEnded = r.end.abandoned == "" && r.k6.ExitCode() == 0
}

// watch samples the service, the feed chain when the run has one and the
// PgBouncer pools when the run judges them, while k6 runs. It returns when
// k6 or the service has exited, with abandoned empty, or when the run
// cannot go on for another reason, with that reason.
func (r *runner) watch(ctx context.Context) (seen watched) {
	ticker := time.NewTicker(r.cfg.SampleEvery)
	defer ticker.Stop()
	limit := time.NewTimer(r.length() + r.slack)
	defer limit.Stop()

	r.take(ctx, &seen)
	for {
		select {
		case <-ticker.C:
			r.take(ctx, &seen)
		case <-r.k6.Exited():
			return seen
		case <-r.service.Exited():
			// A crash: noteExits finds the service gone and says so.
			return seen
		case <-limit.C:
			seen.abandoned = fmt.Sprintf("k6 was still running %s after the load should have ended", r.slack)
			return seen
		case <-ctx.Done():
			seen.abandoned = harness.ErrInterrupted.Error()
			return seen
		}
	}
}

// take takes one sample of everything watched, and prints the progress
// line every progressEvery samples, counted before this one.
func (r *runner) take(ctx context.Context, seen *watched) {
	if ctx.Err() != nil {
		return
	}
	show := len(seen.samples)%progressEvery == 0
	ofService := r.takeOfService(ctx, seen)
	var ofChain *measure.ChainSample
	if r.feed != nil {
		ofChain = r.feed.Take(ctx, r.client, r.loadStarted, r.logger)
	}
	if show && ofService != nil {
		r.logger.Print(progress(*ofService, ofChain))
	}
	if r.pools != nil {
		seen.takeOfPgBouncer(ctx, r.cfg.StatsDSN, r.pools, r.loadStarted, r.logger)
	}
}

// takeOfService takes a sample of the service, or counts it failed.
func (r *runner) takeOfService(ctx context.Context, seen *watched) *measure.Sample {
	taken, err := measure.TakeSample(ctx, r.client, r.serviceURL+"/metrics", filepath.Base(r.cfg.ServicePath), r.loadStarted, r.serviceStarted)
	if err != nil {
		seen.failed++
		r.logger.Printf("%s: sample failed: %v", time.Since(r.loadStarted).Round(time.Second), err)
		return nil
	}
	seen.samples = append(seen.samples, taken)
	return &seen.samples[len(seen.samples)-1]
}

// takeOfPgBouncer takes a sample of the PgBouncer pools, or counts it
// failed.
func (seen *watched) takeOfPgBouncer(ctx context.Context, statsDSN string, pools []measure.PoolKey, loadStarted time.Time, logger *log.Logger) {
	taken, err := measure.TakePgBouncerSample(ctx, statsDSN, pools, loadStarted)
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

// waitForE2E gives the end-to-end tests until e2eTimeout from the load's
// start to end; the run halts them past it.
func (r *runner) waitForE2E(ctx context.Context) {
	if r.e2e == nil || r.end.abandoned != "" {
		return
	}
	select {
	case <-r.e2e.Exited():
	case <-time.After(e2eTimeout - time.Since(r.loadStarted)):
		r.end.e2eTimedOut = true
		r.e2e.Halt()
	case <-ctx.Done():
	}
}

// waitForSiteK6 lets k6 on the site's pages write its summary.
func (r *runner) waitForSiteK6(ctx context.Context) {
	if r.siteK6 == nil {
		return
	}
	select {
	case <-r.siteK6.Exited():
	case <-time.After(harness.HangAfter):
	case <-ctx.Done():
	}
}

// noteExits names why the run was abandoned. Nothing has asked a service
// to stop yet, so one that is gone crashed; this is checked here and not
// only while watching, so that a crash in the load's last moment, when k6
// exits too, is not missed.
func (r *runner) noteExits(ctx context.Context) {
	r.end.serviceDied = r.service.HasExited()
	bets, rt, settlement, site := r.bets, r.realtime, r.settlement, r.site
	switch {
	case ctx.Err() != nil:
		// An interrupt reaches k6 and the service too, and either may have
		// exited before the harness saw the signal.
		r.end.abandoned = harness.ErrInterrupted.Error()
	case r.end.serviceDied:
		r.end.abandoned = "the service exited during the run: " + r.service.Ending()
	case bets != nil && bets.BFF.HasExited():
		r.end.abandoned = "BFF exited during the run: " + bets.BFF.Ending()
	case bets != nil && bets.Player.HasExited():
		r.end.abandoned = "player-service exited during the run: " + bets.Player.Ending()
	case rt != nil && rt.Child.HasExited():
		r.end.abandoned = "realtime-service exited during the run: " + rt.Child.Ending()
	case settlement != nil && settlement.HasExited():
		r.end.abandoned = "settlement-service exited during the run: " + settlement.Ending()
	case site != nil && site.Child.HasExited():
		r.end.abandoned = "the site exited during the run: " + site.Child.Ending()
	}
}

// stopSite stops the site with the load. It reads the catalog from BFF
// every second, and each second of a BFF client is a rate counter in Redis;
// INFO keyspace counts an expired counter until Redis reclaims it, which
// takes minutes among the history names. Left running, the site would add
// its counters to the keys the run is judged by at its end
// (line_names_keys_end).
func (r *runner) stopSite() {
	if r.site == nil {
		return
	}
	r.end.siteCrashed = r.site.Child.HasExited()
	r.site.Child.Halt()
	r.feed.StopSamplingSite()
}

// progress is the line the harness prints while the load runs: what the
// service shows, and what the feed chain shows when there is one.
func progress(service measure.Sample, feed *measure.ChainSample) string {
	f := measure.Format
	line := fmt.Sprintf("%s: RSS %s MiB, %s goroutines, %s ledger violations, last ledger check %s s ago, "+
		"outbox %s waiting for %s s, line %s s behind, %s selections",
		service.At.Round(time.Second), f(service.RSSBytes/measure.MiB), f(service.Goroutines),
		f(service.Violations), f(service.ReconcileAge.Seconds()),
		f(service.OutboxPending), f(service.OutboxAge.Seconds()), f(service.ProjectionLag.Seconds()),
		f(service.LineSelections))
	if feed == nil {
		return line
	}
	return line + fmt.Sprintf("; line-service: RSS %s MiB, %s goroutines, %s selections, %s messages behind, catalog %s s old; "+
		"feed-simulator: RSS %s MiB, %s goroutines; Redis %s MiB",
		f(feed.Line.RSSBytes/measure.MiB), f(feed.Line.Goroutines), f(feed.Line.Selections),
		f(feed.Line.ConsumerLag), f(feed.CatalogAge.Seconds()),
		f(feed.Feed.RSSBytes/measure.MiB), f(feed.Feed.Goroutines),
		f(feed.RedisUsedMemoryBytes/measure.MiB))
}
