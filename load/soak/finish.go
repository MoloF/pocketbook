package main

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
)

// finish ends a run whose load has stopped: the last events and samples
// come in, the bets, players and settlement are checked, the feed chain
// ends, every service stops in order, and the Kafka log they leave is read.
// A step an interrupt cuts short leaves the run unjudged.
func (r *runner) finish(ctx context.Context) {
	r.endBets(ctx)
	r.endRealtimeLoad(ctx)
	r.takeLastSample(ctx)
	r.judgeBets(ctx)
	r.endFeed(ctx)
	r.askNames(ctx)
	r.judgeSettlement(ctx)
	r.finishRealtime(ctx)
	r.stopServices()
	r.readKafkaLog(ctx)
}

// endBets waits for the bets, which run as long as the requests and were
// started first; a run cut short stops them where they are. Then the last
// bets' events come in.
func (r *runner) endBets(ctx context.Context) {
	if !r.end.loadEnded {
		r.stopLoads()
	}
	if r.betsEnded == nil {
		return
	}
	<-r.betsEnded
	if r.end.loadEnded && r.bets.DrainEvents(ctx) != nil {
		r.interrupt()
	}
}

// endRealtimeLoad stops realtime clients changing their topics; they stay
// connected while the last bets' events reach them.
func (r *runner) endRealtimeLoad(ctx context.Context) {
	if r.realtime == nil {
		return
	}
	r.realtime.Stop()
	if r.end.loadEnded {
		r.realtime.Drain(ctx)
	}
}

// takeLastSample samples the service once more after its next ledger
// check: the samples so far show the ledger before the last bets.
func (r *runner) takeLastSample(ctx context.Context) {
	r.found.failedSamples = r.seen.failed
	if r.bets == nil || !r.end.loadEnded {
		return
	}
	wait := measure.CheckWait(r.cfg.ReconcileEvery)
	last, err := measure.LastSample(ctx, r.client, wait, r.loadStarted, r.serviceStarted, r.serviceURL+"/metrics", filepath.Base(r.cfg.ServicePath))
	switch {
	case ctx.Err() != nil:
		r.interrupt()
	case err != nil:
		r.found.failedSamples++
		r.logger.Printf("the sample after the bets failed: %v", err)
	default:
		r.found.samples = append(r.found.samples, last)
		if r.feed != nil {
			r.feed.Take(ctx, r.client, r.loadStarted, r.logger)
		}
	}
}

// judgeBets checks the bets against the events and the database, and the
// players' /me calls against player.events and the service's projection.
// The service stops after it: the check reads its database.
func (r *runner) judgeBets(ctx context.Context) {
	if r.bets == nil || !r.end.loadEnded {
		return
	}
	measured, failures := r.bets.Judge(ctx, !r.p.EndToEnd)
	r.found.bets, r.found.betFailures = &measured, failures
	players, err := r.bets.JudgePlayers(ctx)
	switch {
	case errors.Is(err, harness.ErrInterrupted):
		r.interrupt()
	case err != nil:
		r.found.betFailures = append(r.found.betFailures, err.Error())
	default:
		r.found.players = &players
	}
	// The database check came through wallet_load after the last sample:
	// one more PgBouncer sample counts its transactions and waits.
	if r.pools != nil && ctx.Err() == nil {
		r.seen.takeOfPgBouncer(ctx, r.cfg.StatsDSN, r.pools, r.loadStarted, r.logger)
	}
}

// endFeed stops the feed and checks the line closes, empties and matches
// its catalog. wallet-service still runs, so its line copy empties too.
func (r *runner) endFeed(ctx context.Context) {
	if r.feed == nil || !r.end.loadEnded {
		return
	}
	r.feed.Finish(ctx, r.client, r.serviceURL+"/metrics", r.logger)
	if ctx.Err() != nil {
		r.interrupt()
	}
}

// askNames asks BFF, which runs whenever the chain does, for the names of
// the run's history.
func (r *runner) askNames(ctx context.Context) {
	if r.feed == nil || r.bets == nil || !r.end.loadEnded {
		return
	}
	r.feed.AskNames(ctx, r.client, r.bets.BFFURL, r.logger)
	if ctx.Err() != nil {
		r.interrupt()
	}
}

// judgeSettlement checks every bet is settled by its result's latest
// version, or voided, now that the markets are closed. The voids go
// through BFF, so this comes before BFF stops.
func (r *runner) judgeSettlement(ctx context.Context) {
	if r.bets == nil || r.feed == nil || !r.end.loadEnded {
		return
	}
	measured, err := r.bets.JudgeSettlement(ctx, r.feed.Watch().ResultsSoFar)
	switch {
	case ctx.Err() != nil:
		r.interrupt()
	case err != nil:
		r.found.settlementFailures = append(r.found.settlementFailures, err.Error())
	default:
		r.found.settled = &measured
		r.found.settlementFailures = r.bets.VoidFailures()
		if !r.p.EndToEnd {
			r.found.settlementFailures = append(measured.Failures(), r.found.settlementFailures...)
		}
		r.logger.Printf("the settlement: %d bets settled, %d settled again, %d voided before and %d after their settlement; %d unsettled, %d with wrong money",
			measured.Settled, measured.Resettled, measured.VoidedBefore, measured.VoidedAfter, measured.UnsettledEnd, measured.MoneyMismatches)
	}
}

// finishRealtime lets the realtime clients go, brings twenty back and stops
// the service under them; their tickets come from BFF.
func (r *runner) finishRealtime(ctx context.Context) {
	if r.realtime == nil || !r.end.loadEnded {
		return
	}
	r.realtime.Finish(ctx, r.client, r.logger)
	if ctx.Err() != nil {
		r.interrupt()
	}
}

// stopServices stops BFF before the services it calls, then the rest. A
// service gone before this crashed.
func (r *runner) stopServices() {
	if r.bets != nil {
		r.bets.StopBFF()
		if r.bets.Player != nil {
			r.end.playerCrashed = r.bets.Player.HasExited()
			r.bets.Player.Halt()
		}
	}
	if r.settlement != nil {
		r.end.settlementCrashed = r.settlement.HasExited()
		r.settlement.Halt()
	}
	r.service.Halt()
	if r.feed != nil {
		r.feed.Halt()
	}
}

// readKafkaLog reads what the run left in Kafka now that nothing writes to
// it, before the canary reads every topic.
func (r *runner) readKafkaLog(ctx context.Context) {
	if r.feed == nil || !r.end.loadEnded {
		return
	}
	r.feed.ReadKafkaLog(ctx, r.logger)
}

// searchCanary searches what the run left for the players' personal data,
// once every service has stopped and written its last line and span.
func (r *runner) searchCanary(ctx context.Context) {
	if r.canary == nil || !r.end.loadEnded {
		return
	}
	if !harness.Sleep(ctx, canary.SpansFlush) {
		r.interrupt()
		return
	}
	logs, err := canary.ServiceLogs(r.files.base)
	if err != nil {
		r.found.canaryFailures = append(r.found.canaryFailures, err.Error())
	}
	outcome, failures := r.canary.Search(ctx, canarySourcesOf(r.cfg, r.bets, logs))
	r.found.canary, r.found.canaryFailures = &outcome, append(r.found.canaryFailures, failures...)
	r.logger.Printf("the canary searched %d sources in %d forms and found %d hits; the Collector wrote %s MiB of spans during the run",
		len(outcome.Sources), outcome.Forms, outcome.Hits, measure.Format(float64(outcome.SpanBytesWritten)/measure.MiB))
}

// canarySourcesOf is what the run's canary searches: the services' logs,
// Kafka, PostgreSQL, and Keycloak's database and log. Keycloak's database
// must hold one of the logins the run signed up; a run without bets has
// none, and the database is read without that check.
func canarySourcesOf(cfg chain.Config, bets *load.Bets, logs []string) canary.Sources {
	var logins []string
	if bets != nil {
		logins = bets.Players
	}
	return canary.Sources{
		Logs: logs, Broker: cfg.KafkaBroker, DSN: cfg.CanaryDSN,
		Keycloak: canary.KeycloakDatabase(cfg.ComposeFile, cfg.EnvFile), Logins: logins,
		KeycloakLog: canary.KeycloakLog(cfg.ComposeFile, cfg.EnvFile),
	}
}
