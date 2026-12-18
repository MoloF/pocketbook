package measuretest

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// HealthySummary is what k6 reports after five minutes at 100 requests per
// second against a service that is well.
func HealthySummary() measure.K6Summary {
	return measure.K6Summary{
		Requests:  30000,
		LatencyMs: measure.Latency{P50: 0.5, P95: 1, P99: 2, Worst: 20},
	}
}

// HealthyBets is what five minutes at 50 bets per second come to on a
// service that is well.
func HealthyBets() *measure.BetsOutcome {
	return &measure.BetsOutcome{
		Bets:           15000,
		Answers:        map[string]int{"accepted": 9000, "PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED": 3000},
		RefusedHigher:  60,
		Repeats:        1500,
		Aborted:        20,
		LatencyMs:      measure.Latency{P50: 4, P95: 9, P99: 15, Worst: 60},
		EventLatencyMs: measure.Latency{P50: 40, P95: 90, P99: 120, Worst: 300},
		ThroughBFF:     true,
		Unauthorized:   300,
		Forbidden:      300,
		RateLimited:    600,
	}
}

// HealthyChain is what five minutes of a feed at 100 updates a second come
// to when line-service keeps up with it.
func HealthyChain() *measure.ChainOutcome {
	return &measure.ChainOutcome{
		Seed: 4242,
		ChainMeasured: measure.ChainMeasured{
			UpdatesSeen:     30100,
			UpdatesInWindow: 30000,
			FeedRateShare:   1,
			StatesSeen:      27000,
			Tombstones:      600,
			LatencyMs:       measure.Latency{P50: 8, P95: 20, P99: 35, Worst: 120},
		},
		LineSelectionsPeak: map[string]float64{measure.LineProcess: 500, measure.WalletProcess: 500, measure.RealtimeProcess: 500},
		RestoreS:           map[string]float64{measure.LineProcess: 1.5, measure.WalletProcess: 0.8, measure.RealtimeProcess: 0.6},
		KafkaLog: &measure.KafkaLogGrowth{
			AtStartMiB: 2, AtEndMiB: 50.5, GrowthMiB: 48.5,
			TopTopics: []measure.TopicGrowth{
				{Topic: "feed.odds", GrowthMiB: 20},
				{Topic: "line.odds", GrowthMiB: 12.5},
				{Topic: "bet.events", GrowthMiB: 6},
			},
		},
	}
}

// HealthyRealtime is what the clients of realtime-service come to in five
// minutes on a service that is well; the samples of the chain give the
// rest.
func HealthyRealtime() *measure.RealtimeOutcome {
	return &measure.RealtimeOutcome{
		GoroutinesBaseline: 30, GoroutinesEnd: 32, GoroutinesEndExcess: 2,
		Deltas: 300000, DeltasBeforeLoad: 110000, DeltaLatencyMs: measure.Latency{P50: 3, P95: 8, P99: 15, Worst: 80},
		BetEvents: 9000, EventsExpected: 8900, EventsExcused: 100,
		EventLatencyMs:    measure.Latency{P50: 40, P95: 90, P99: 130, Worst: 400},
		SlowClientsClosed: 10, UnknownCommandsClosed: 60,
		ShutdownS: 0.4,
	}
}

// HealthySettlement is what the check of the bets at the end of five
// minutes comes to on services that are well; the samples of the chain give
// the rest.
func HealthySettlement() *measure.SettlementOutcome {
	return &measure.SettlementOutcome{SettlementMeasured: measure.SettlementMeasured{
		Results: 3000, Corrections: 150,
		Settled: 8800, Resettled: 300, VoidedBefore: 90, VoidedAfter: 90,
		LatencyMs: measure.Latency{P50: 120, P95: 300, P99: 600, Worst: 1500},
	}}
}

// HealthyPlayer is what player-service and the players of a healthy soak
// come to.
func HealthyPlayer() *measure.PlayerOutcome {
	return &measure.PlayerOutcome{
		PlayerMeasured: measure.PlayerMeasured{
			Registered: profile.PlayerCount + profile.EraserCount, Erased: profile.EraserCount, LimitsSet: 300, LimitChanges: 180, Reads: 300,
			LatencyMs:      measure.Latency{P50: 4, P95: 9, P99: 20, Worst: 40},
			EventsExpected: profile.PlayerCount + profile.EraserCount + 180 + profile.EraserCount,
		},
		MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 30, GoroutinesSlopePerMin: 0, GoroutinesPeak: 40,
		OutboxAgeWorstS: 0.2, PoolPeakShare: 0.4, PoolAcquireWaitS: 0,
	}
}

// HealthyCanary is what the canary of a healthy run finds: nothing, in
// every source.
func HealthyCanary() *canary.Outcome {
	return &canary.Outcome{
		Forms: len(canary.Forms("piiabcdefgh012345678")),
		Sources: []canary.Source{
			{Name: "soak-wallet.log", Bytes: 1 << 20, Items: 5000},
			{Name: "spans", Bytes: 50 << 20, Items: 2000},
			{Name: "kafka", Bytes: 10 << 20, Items: 90000},
			{Name: "table player.players", Bytes: 40000, Items: 105},
		},
		SpanBytesWritten: 5 << 20,
	}
}

// HealthySite is what five minutes of pages of both brands come to when
// the site and web-proxy keep up with them.
func HealthySite() *measure.SiteOutcome {
	return &measure.SiteOutcome{
		MemoryOutcome: measure.MemoryOutcome{MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 120, HeapSlopeMiBPerMin: 0.05, HeapPeakMiB: 40},
		V8HeapOutcome: measure.V8HeapOutcome{
			HeapTotalSlopeMiBPerMin: 0.02, HeapTotalPeakMiB: 48, NewSpacePeakMiB: 16,
			OutsideHeapSlopeMiBPerMin: 0.08, OutsideHeapPeakMiB: 74,
		},
		TTFBMs:                    measure.Latency{P50: 8, P95: 20, P99: 40, Worst: 90},
		Pages:                     15000,
		LiveHeapReadings:          38,
		LoopDelayP99Ms:            15,
		LoopDelayWorstMs:          60,
		CatalogAgeWorstS:          1.5,
		ProxyMemorySlopeMiBPerMin: 0.01,
		ProxyMemoryPeakMiB:        12,
	}
}
