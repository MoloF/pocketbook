package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/report"
	"github.com/MoloF/pocketbook/load/soak/verdict"
)

// withoutSiteNote is the report's note on a run with SITE=off.
const withoutSiteNote = "The site did not run (SITE=off); its budgets were not judged."

// writeReport measures the run, judges it against the profile's budgets,
// and writes and prints the report. It returns whether the run passed.
func (r *runner) writeReport() (bool, error) {
	rep := report.Report{
		Profile:          r.p.Name,
		StartedAt:        r.started,
		Duration:         r.p.Duration,
		Rate:             r.p.Rate,
		BetRate:          r.p.BetRate,
		FeedRate:         r.p.FeedRate,
		Host:             report.ThisHost(),
		Samples:          r.found.samples,
		PgBouncerSamples: r.seen.pgbouncer,
	}
	if r.feed != nil {
		result := r.feed.Result()
		rep.ChainSamples = result.Samples
		rep.Notes = append(rep.Notes, result.Notes...)
	}
	if r.site != nil {
		rep.SiteWarmup = r.p.SiteWarmup
		rep.SiteAgeAtLoadStart = profile.Duration(r.loadStarted.Sub(r.site.Started).Round(time.Millisecond))
	}
	if r.cfg.WithoutSite {
		rep.Notes = append(rep.Notes, withoutSiteNote)
	}
	rep.Failures = r.failures()
	if r.realtime != nil && r.end.loadEnded && r.p.EndToEnd {
		// An e2e run does not judge the realtime probes; its report says
		// how they went.
		rep.Notes = append(rep.Notes, verdict.ProbeNotes(r.realtime.Failures(true), r.realtime.Failures(false))...)
	}
	if r.end.loadEnded {
		outcome, err := r.outcome()
		if err != nil {
			rep.Failures = append(rep.Failures, fmt.Sprintf("%v", err))
		} else {
			rep.Outcome = &outcome
			rep.Checks = verdict.Judge(r.p.Budgets, outcome)
		}
	}

	rep.Passed = len(rep.Failures) == 0 && verdict.AllPass(rep.Checks)
	if err := rep.Write(r.files.base); err != nil {
		return false, err
	}
	rep.Print(r.logger)
	r.logger.Printf("report: %s.md and %s.json", r.files.base, r.files.base)
	return rep.Passed, nil
}

// outcome turns the samples and what the end of the run found into the
// numbers the budgets are written in.
func (r *runner) outcome() (measure.Outcome, error) {
	var feedOutcome *measure.ChainOutcome
	var chainSamples []measure.ChainSample
	if r.feed != nil {
		restore := time.Duration(0)
		if r.bets != nil {
			restore = r.bets.Restore
		}
		feedOutcome = r.feed.Measured(r.p, measure.Window{From: r.loadStarted, To: r.loadStarted.Add(r.length())}, restore)
		chainSamples = r.feed.Result().Samples
	}
	var realtime *measure.RealtimeOutcome
	if r.realtime != nil {
		realtime = r.realtime.Measured(r.feed.Result().LineRecords, r.loadStarted)
		if feedOutcome != nil {
			feedOutcome.RestoreS[measure.RealtimeProcess] = r.realtime.Restore.Seconds()
		}
	}
	var settlement *measure.SettlementOutcome
	if r.found.settled != nil {
		settlement = &measure.SettlementOutcome{SettlementMeasured: *r.found.settled}
	}
	measured, err := measure.ReadOutcome(r.p, r.files.summary, r.found.samples, r.found.bets, feedOutcome, chainSamples, realtime, settlement)
	if err == nil && r.pools != nil {
		measured.PgBouncer, err = measure.PgBouncer(r.seen.pgbouncer)
	}
	if err == nil && r.found.players != nil {
		measured.Player = &measure.PlayerOutcome{PlayerMeasured: *r.found.players}
		err = measured.Player.FromSamples(chainSamples, r.length())
	}
	measured.Canary = r.found.canary
	if r.keycloak != nil {
		measured.Keycloak = r.keycloak.Measured(chainSamples)
	}
	if err == nil && r.site != nil {
		measured.Site, err = r.siteOutcome(chainSamples)
	}
	return measured, err
}

// siteOutcome measures the site from its samples and, when k6 loaded its
// pages, from k6's summary of them.
func (r *runner) siteOutcome(samples []measure.ChainSample) (*measure.SiteOutcome, error) {
	var pages *measure.SitePages
	if r.siteK6 != nil {
		read, err := measure.ReadSitePages(r.files.sitePages)
		if err != nil {
			return nil, err
		}
		pages = &read
	}
	return measure.Site(samples, r.length(), pages)
}

// failureList collects the reasons a run fails beyond its budgets.
type failureList []string

func (f *failureList) add(format string, args ...any) {
	*f = append(*f, fmt.Sprintf(format, args...))
}

func (f *failureList) addAll(failures []string) {
	for _, failure := range failures {
		f.add("%s", failure)
	}
}

// failures are the reasons the run fails beyond its budgets, in the order
// the report lists them.
func (r *runner) failures() []string {
	f := failureList{}
	r.loadFailures(&f)
	r.serviceFailures(&f)
	r.betsFailures(&f)
	f.addAll(r.found.canaryFailures)
	r.feedFailures(&f)
	f.addAll(r.found.betFailures)
	r.settlementFailures(&f)
	r.siteFailures(&f)
	r.e2eFailures(&f)
	if r.realtime != nil && r.end.loadEnded {
		f.addAll(r.realtime.Failures(!r.p.EndToEnd))
	}
	return f
}

// loadFailures names a load that did not end, and the samples and
// PgBouncer readings that were missed.
func (r *runner) loadFailures(f *failureList) {
	switch {
	case r.end.abandoned != "":
		f.add("%s", r.end.abandoned)
	case !r.end.loadEnded:
		f.add("k6 failed: %s; its log is %s", r.k6.Ending(), r.files.k6Log)
	}
	if failed := r.found.failedSamples; failed > 0 {
		f.add("%d of %d samples failed: the service did not give its /metrics within %s",
			failed, failed+len(r.found.samples), harness.HangAfter)
	}
	if failed := r.seen.failedPgBouncer; failed > 0 {
		f.add("%d of %d samples of PgBouncer failed, the first: %s",
			failed, failed+len(r.seen.pgbouncer), r.seen.firstPgBouncerError)
	}
}

func (r *runner) serviceFailures(f *failureList) {
	if !r.end.serviceDied && r.service.ExitCode() != 0 {
		f.add("the service did not stop cleanly within %s: %s; its log is %s",
			chain.StopGrace, r.service.Ending(), r.files.serviceLog)
	}
}

// betsFailures names what BFF and player-service did wrong, and the
// players' own failures.
func (r *runner) betsFailures(f *failureList) {
	bets := r.bets
	if bets == nil {
		return
	}
	f.addAll(bets.BFFFailures())
	switch {
	case r.end.playerCrashed && !strings.HasPrefix(r.end.abandoned, "player-service exited"):
		f.add("player-service exited before the run asked it to stop: %s; its log is %s", bets.Player.Ending(), bets.PlayerLog)
	case bets.Player != nil && !r.end.playerCrashed && bets.Player.ExitCode() != 0:
		f.add("player-service did not stop cleanly within %s: %s; its log is %s", chain.StopGrace, bets.Player.Ending(), bets.PlayerLog)
	}
	if r.end.loadEnded {
		f.addAll(bets.PlayerFailures())
	}
}

func (r *runner) feedFailures(f *failureList) {
	if r.feed == nil {
		return
	}
	result := r.feed.Result()
	if result.Failed > 0 {
		f.add("%d of %d samples of the chain failed, the first: %s",
			result.Failed, result.Failed+len(result.Samples), result.FirstError)
	}
	f.addAll(result.Failures)
}

func (r *runner) settlementFailures(f *failureList) {
	settlement, crashed := r.settlement, r.end.settlementCrashed
	switch {
	case crashed && !strings.HasPrefix(r.end.abandoned, "settlement-service exited"):
		f.add("settlement-service exited before the run asked it to stop: %s; its log is %s", settlement.Ending(), r.files.settlementLog)
	case settlement != nil && !crashed && settlement.ExitCode() != 0:
		f.add("settlement-service did not stop cleanly within %s: %s; its log is %s", chain.StopGrace, settlement.Ending(), r.files.settlementLog)
	}
	f.addAll(r.found.settlementFailures)
}

func (r *runner) siteFailures(f *failureList) {
	site, crashed := r.site, r.end.siteCrashed
	switch {
	case crashed && !strings.HasPrefix(r.end.abandoned, "the site exited"):
		f.add("the site exited before the run asked it to stop: %s; its log is %s", site.Child.Ending(), site.Log)
	case site != nil && !crashed && site.Child.ExitCode() != 0:
		f.add("the site did not stop cleanly within %s: %s; its log is %s", chain.StopGrace, site.Child.Ending(), site.Log)
	}
	if r.siteK6 != nil && r.siteK6.ExitCode() != 0 {
		f.add("k6 of the pages of the site failed: %s; its log is %s", r.siteK6.Ending(), r.files.siteK6Log)
	}
}

func (r *runner) e2eFailures(f *failureList) {
	switch {
	case r.end.e2eTimedOut:
		f.add("the end-to-end tests did not end within %s; their output is %s", e2eTimeout, r.files.e2eLog)
	case r.e2e != nil && r.e2e.ExitCode() != 0:
		f.add("the end-to-end tests failed: %s; their output is %s", r.e2e.Ending(), r.files.e2eLog)
	}
}
