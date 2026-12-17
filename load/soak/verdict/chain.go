package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// chain adds the checks of the feed chain: feed-simulator, line-service, the
// copies of the line and the catalog beside them. A profile budgets them
// only when it has a feed.
func (l *checklist) chain(b profile.Budgets, chain *measure.ChainOutcome) {
	if chain == nil {
		return
	}
	l.shareAtLeast("feed rate", chain.FeedRateShare, b.FeedRateShare)
	l.atMost("line latency p50", "ms", chain.LatencyMs.P50, b.LineLatencyP50Ms)
	l.atMost("line latency p99", "ms", chain.LatencyMs.P99, b.LineLatencyP99Ms)
	l.atMost("line updates lost", "updates", float64(chain.UpdatesLost), b.LineUpdatesLost)
	l.atMost("line version regressions", "states", float64(chain.VersionRegressions), b.LineVersionRegressions)
	l.atMost("line consumer lag worst", "messages", chain.LineConsumerLagWorst, b.LineConsumerLagWorst)
	l.each("line selections peak ", "selections", chain.LineSelectionsPeak, b.LineSelectionsPeak)
	l.each("restore ", "s", chain.RestoreS, b.LineRestoreWorstS)
	l.atMost("catalog age worst", "s", chain.CatalogAgeWorstS, b.CatalogAgeWorstS)
	l.atMost("catalog mismatches", "mismatches", float64(chain.CatalogMismatches), b.CatalogMismatches)
	l.atMost("Redis used memory growth", "MiB", chain.RedisUsedMemoryGrowthMiB, b.RedisUsedMemoryGrowthMiB)
	l.atMost("line names keys at the end", "keys", chain.LineNamesKeysEnd, b.LineNamesKeysEnd)
	l.atMost("line names missing", "names", namesMissing(chain), b.LineNamesMissing)
	l.memory("line ", chain.LineMemory, b.LineMemorySlopeMiBPerMin, b.LineMemoryPeakMiB, b.LineHeapSlopeMiBPerMin)
	l.atMost("line goroutines slope", "per min", chain.LineGoroutinesSlopePerMin, b.LineGoroutinesSlopePerMin)
	l.atMost("line goroutines peak", "goroutines", chain.LineGoroutinesPeak, b.LineGoroutinesPeak)
	l.memory("feed ", chain.FeedMemory, b.FeedMemorySlopeMiBPerMin, b.FeedMemoryPeakMiB, b.FeedHeapSlopeMiBPerMin)
	l.atMost("feed goroutines slope", "per min", chain.FeedGoroutinesSlopePerMin, b.FeedGoroutinesSlopePerMin)
	l.atMost("feed goroutines peak", "goroutines", chain.FeedGoroutinesPeak, b.FeedGoroutinesPeak)
}

// namesMissing is how many selections and matches of the run went without
// their names: names never asked for are as many missing as there could be.
func namesMissing(chain *measure.ChainOutcome) float64 {
	if chain.LineNamesMissing < 0 {
		return float64(chain.LineSelections.Selections + chain.LineSelections.Matches)
	}
	return float64(chain.LineNamesMissing)
}
