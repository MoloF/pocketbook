package measuretest

import (
	"time"

	"github.com/MoloF/pocketbook/load/soak/profile"
)

// Value is a budget's value, which a profile holds as a pointer: a budget
// that is not set is nil.
func Value(v float64) *float64 { return &v }

// SoakOfFiveMinutes is the soak profile with the budgets of the plan.
func SoakOfFiveMinutes() profile.Profile {
	var budgets profile.Budgets
	setServiceBudgets(&budgets)
	setBetBudgets(&budgets)
	setBFFBudgets(&budgets)
	setChainBudgets(&budgets)
	setRealtimeBudgets(&budgets)
	setSettlementBudgets(&budgets)
	setPlayerBudgets(&budgets)
	setSiteBudgets(&budgets)
	return profile.Profile{
		Name:       profile.SoakProfile,
		Rate:       100,
		BetRate:    50,
		ReadRate:   20,
		FeedRate:   100,
		PlayerRate: 1,
		SiteRate:   20,
		SiteWarmup: profile.Duration(3 * time.Minute),
		Duration:   profile.Duration(5 * time.Minute),
		Budgets:    budgets,
	}
}

func setServiceBudgets(b *profile.Budgets) {
	b.LatencyP50Ms = Value(5)
	b.LatencyP95Ms = Value(20)
	b.LatencyP99Ms = Value(50)
	b.LatencyWorstMs = Value(1000)
	b.Errors = Value(0)
	b.Hangs = Value(0)
	b.MemorySlopeMiBPerMin = Value(1)
	b.HeapSlopeMiBPerMin = Value(1)
	b.MemoryPeakMiB = Value(200)
	b.GoroutinesSlopePerMin = Value(1)
	b.GoroutinesPeak = Value(400)
	b.RateShare = Value(0.95)
	b.InvariantViolations = Value(0)
	b.ReconcileAgeWorstS = Value(15)
	b.PoolInUseShare = Value(0.9)
	b.WorkerPoolAcquireWaitS = Value(1)
	b.WatchdogStalls = Value(0)
	b.DeadLetters = Value(0)
	b.OutboxAgeWorstS = Value(1)
	b.ConsumerLagWorst = Value(100)
	b.ProjectionLagWorstS = Value(5)
}

func setBetBudgets(b *profile.Budgets) {
	b.BetLatencyP50Ms = Value(20)
	b.BetLatencyP95Ms = Value(50)
	b.BetLatencyP99Ms = Value(100)
	b.BetLatencyWorstMs = Value(2000)
	b.BetErrors = Value(0)
	b.BetRateShare = Value(0.95)
	b.IdempotencyViolations = Value(0)
	b.EventsLost = Value(0)
	b.EventsDuplicateEffects = Value(0)
	b.EventLatencyP50Ms = Value(150)
	b.EventLatencyP99Ms = Value(500)
	b.RateLimitedUnexpected = Value(0)
}

func setBFFBudgets(b *profile.Budgets) {
	b.BFFMemorySlopeMiBPerMin = Value(1)
	b.BFFHeapSlopeMiBPerMin = Value(1)
	b.BFFMemoryPeakMiB = Value(150)
	b.BFFGoroutinesSlopePerMin = Value(1)
	b.BFFGoroutinesPeak = Value(300)
	b.BFFRateLimitFailures = Value(0)
	b.BFFRedisPoolTimeouts = Value(0)
	b.BFFRedisPoolWaitS = Value(1)
	b.PgBouncerWaitWorstMs = Value(100)
	b.PgBouncerWaitPerXactMs = Value(5)
}

func setChainBudgets(b *profile.Budgets) {
	b.FeedRateShare = Value(0.95)
	b.LineLatencyP50Ms = Value(50)
	b.LineLatencyP99Ms = Value(200)
	b.LineUpdatesLost = Value(0)
	b.LineVersionRegressions = Value(0)
	b.LineConsumerLagWorst = Value(100)
	b.LineSelectionsPeak = Value(800)
	b.LineRestoreWorstS = Value(10)
	b.CatalogAgeWorstS = Value(5)
	b.CatalogMismatches = Value(0)
	b.RedisUsedMemoryGrowthMiB = Value(32)
	b.LineNamesKeysEnd = Value(5)
	b.LineNamesMissing = Value(0)
	b.LineMemorySlopeMiBPerMin = Value(1)
	b.LineHeapSlopeMiBPerMin = Value(1)
	b.LineMemoryPeakMiB = Value(100)
	b.LineGoroutinesSlopePerMin = Value(1)
	b.LineGoroutinesPeak = Value(150)
	b.FeedMemorySlopeMiBPerMin = Value(1)
	b.FeedHeapSlopeMiBPerMin = Value(1)
	b.FeedMemoryPeakMiB = Value(64)
	b.FeedGoroutinesSlopePerMin = Value(1)
	b.FeedGoroutinesPeak = Value(50)
}

func setRealtimeBudgets(b *profile.Budgets) {
	b.RealtimeMemorySlopeMiBPerMin = Value(1)
	b.RealtimeHeapSlopeMiBPerMin = Value(1)
	b.RealtimeMemoryPeakMiB = Value(100)
	b.RealtimeGoroutinesSlopePerMin = Value(1)
	b.RealtimeGoroutinesPeak = Value(400)
	b.RealtimeGoroutinesEndExcess = Value(10)
	b.RealtimeConnectionsEnd = Value(0)
	b.RealtimeDeltaLatencyP50Ms = Value(20)
	b.RealtimeDeltaLatencyP99Ms = Value(100)
	b.RealtimeEventLatencyP99Ms = Value(500)
	b.RealtimeEventsMissed = Value(0)
	b.RealtimeSeqViolations = Value(0)
	b.RealtimeUnexpectedCloses = Value(0)
	b.RealtimeGuestPersonalEvents = Value(0)
	b.RealtimeMessagesSkipped = Value(0)
	b.RealtimeProjectionLagWorstS = Value(5)
	b.RealtimeShutdownWorstS = Value(10)
}

func setSettlementBudgets(b *profile.Budgets) {
	b.SettlementMemorySlopeMiBPerMin = Value(1)
	b.SettlementHeapSlopeMiBPerMin = Value(1)
	b.SettlementMemoryPeakMiB = Value(100)
	b.SettlementGoroutinesSlopePerMin = Value(1)
	b.SettlementGoroutinesPeak = Value(300)
	b.SettlementLatencyP50Ms = Value(500)
	b.SettlementLatencyP99Ms = Value(2000)
	b.SettlementUnsettledEnd = Value(0)
	b.SettlementMoneyMismatches = Value(0)
	b.SettlementStaleApplied = Value(0)
	b.SettlementOutboxAgeWorstS = Value(1)
	b.SettlementConsumerLagWorst = Value(100)
}

func setPlayerBudgets(b *profile.Budgets) {
	b.PlayerMemorySlopeMiBPerMin = Value(1)
	b.PlayerHeapSlopeMiBPerMin = Value(1)
	b.PlayerMemoryPeakMiB = Value(100)
	b.PlayerGoroutinesSlopePerMin = Value(1)
	b.PlayerGoroutinesPeak = Value(300)
	b.PlayerLatencyP99Ms = Value(200)
	b.SigninLatencyP99Ms = Value(1000)
	b.PlayerOutboxAgeWorstS = Value(1)
	b.PlayerPoolAcquireWaitS = Value(1)
	b.PlayerEventsLost = Value(0)
	b.PlayerProjectionMismatches = Value(0)
	b.PlayerSignupRetries = Value(3)
	b.PlayerEraseRetries = Value(3)
	b.SigninRetries = Value(3)
	b.RefreshRetries = Value(3)
	b.PIICanaryHits = Value(0)
}

func setSiteBudgets(b *profile.Budgets) {
	b.SiteTTFBP50Ms = Value(25)
	b.SiteTTFBP95Ms = Value(75)
	b.SiteTTFBP99Ms = Value(175)
	b.SiteServerErrorShare = Value(0)
	b.SiteMemorySlopeMiBPerMin = Value(1)
	b.SiteHeapSlopeMiBPerMin = Value(1)
	b.SiteMemoryPeakMiB = Value(500)
	b.SiteLoopDelayP99Ms = Value(100)
	b.SiteLoopDelayWorstMs = Value(700)
	b.SiteWatchdogStalls = Value(0)
	b.ProxyMemorySlopeMiBPerMin = Value(1)
}
