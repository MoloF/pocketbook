package measure

import (
	"fmt"
	"time"
)

// ChainOutcome is what the feed chain came to: what the harness read from
// the two topics, what the line-service, feed-simulator and Redis samples
// showed, and the catalog at the end.
type ChainOutcome struct {
	// Seed is the scenario of feed-simulator: one number names the whole
	// feed of the run, and repeats it.
	Seed uint64 `json:"feed_seed"`
	ChainMeasured
	// LineSelectionsPeak is, for line-service and for wallet-service, the
	// most selections its copy of the line held in a sample.
	LineSelectionsPeak map[string]float64 `json:"line_selections_peak"`
	// RestoreS is how long each service took to open, in seconds:
	// line-service to its first 200 on /healthz, wallet-service to SERVING.
	RestoreS map[string]float64 `json:"restore_s"`
	// The worst of all the samples.
	LineConsumerLagWorst   float64 `json:"line_consumer_lag_worst"`
	CatalogAgeWorstS       float64 `json:"catalog_age_worst_s"`
	RedisUsedMemoryPeakMiB float64 `json:"redis_used_memory_peak_mib"`
	// RedisUsedMemoryAtStartMiB is used_memory when the chain started, and
	// RedisUsedMemoryGrowthMiB the peak above it: what the run added to the
	// shared Redis, without the empty server and the names of earlier runs,
	// which live LINE_NAMES_TTL.
	RedisUsedMemoryAtStartMiB float64 `json:"redis_used_memory_at_start_mib"`
	RedisUsedMemoryGrowthMiB  float64 `json:"redis_used_memory_growth_mib"`
	// KafkaLog is how the stand's Kafka log changed over the run, net of
	// retention and compaction, read when the chain started and once every
	// service had stopped; nil when the broker could not be asked, which a
	// note in the report says.
	KafkaLog *KafkaLogGrowth `json:"kafka_log,omitempty"`
	// The memory and the goroutines of the two processes, as those of the
	// service: the slopes over the last two thirds, the peaks over all of
	// the run.
	LineMemory                MemoryOutcome `json:"line_memory"`
	LineGoroutinesSlopePerMin float64       `json:"line_goroutines_slope_per_min"`
	LineGoroutinesPeak        float64       `json:"line_goroutines_peak"`
	FeedMemory                MemoryOutcome `json:"feed_memory"`
	FeedGoroutinesSlopePerMin float64       `json:"feed_goroutines_slope_per_min"`
	FeedGoroutinesPeak        float64       `json:"feed_goroutines_peak"`
	// The stalls of the watchdogs of the two processes: the budget
	// watchdog_stalls counts them with those of the service.
	LineWatchdogStalls float64 `json:"line_watchdog_stalls"`
	FeedWatchdogStalls float64 `json:"feed_watchdog_stalls"`
	// CatalogMismatches is what the comparison of the catalog in Redis with
	// the line found at the end, CatalogSettling the matches it left out
	// because the harness had just read a message about them.
	CatalogMismatches int      `json:"catalog_mismatches"`
	CatalogSettling   int      `json:"catalog_settling"`
	Mismatches        []string `json:"mismatches,omitempty"`
	// RedisKeysAdded is how many more keys Redis holds once the line is
	// empty at the end than at the start: the run's history names, one a
	// match and one a selection, which live LINE_NAMES_TTL, and the BFF
	// counters still alive. LineSelections is how many selections and
	// matches the line published in the run, and LineNamesKeysEnd the
	// keys added beyond one for each of them.
	RedisKeysAdded   float64       `json:"redis_keys_added"`
	LineSelections   LineSelection `json:"line_selections_of_the_run"`
	LineNamesKeysEnd float64       `json:"line_names_keys_end"`
	// LineNamesMissing counts the selections and the matches of the run
	// whose names BFF did not give at the end, through GET
	// /catalog/selections, as the history of bets asks for them; -1 when
	// they were not asked for.
	LineNamesMissing int `json:"line_names_missing"`
}

// LineSelection counts the selections and the matches of the line of a run.
type LineSelection struct {
	Selections int `json:"selections"`
	Matches    int `json:"matches"`
}

// SelectionsOfTheRun counts the selections and the matches the states of
// line.odds name.
func SelectionsOfTheRun(records []LineRecord) LineSelection {
	selections, matches := map[string]bool{}, map[string]bool{}
	for _, r := range records {
		if r.Tombstone {
			continue
		}
		selections[r.Selection], matches[r.Event] = true, true
	}
	return LineSelection{Selections: len(selections), Matches: len(matches)}
}

// fromSamples fills in what the line-service, feed-simulator and Redis
// samples say. selectionsOfTheService is wallet-service's line_selections
// peak: one budget judges both line copies, each on its own.
func (c *ChainOutcome) fromSamples(samples []ChainSample, selectionsOfTheService float64, run time.Duration) error {
	c.LineSelectionsPeak = map[string]float64{WalletProcess: selectionsOfTheService}
	lineMemory, feedMemory := memoryTrack{goRuntime: true}, memoryTrack{goRuntime: true}
	lineGoroutines := make([]Point, 0, len(samples))
	feedGoroutines := make([]Point, 0, len(samples))
	for _, s := range samples {
		lineMemory.add(s.At, memoryReading{rss: s.Line.RSSBytes, footprint: s.Line.FootprintBytes, heap: s.Line.HeapInuseBytes, reserve: s.Line.RuntimeReserveBytes})
		lineGoroutines = append(lineGoroutines, Point{At: s.At, Value: s.Line.Goroutines})
		feedMemory.add(s.At, memoryReading{rss: s.Feed.RSSBytes, footprint: s.Feed.FootprintBytes, heap: s.Feed.HeapInuseBytes, reserve: s.Feed.RuntimeReserveBytes})
		feedGoroutines = append(feedGoroutines, Point{At: s.At, Value: s.Feed.Goroutines})
		c.LineGoroutinesPeak = max(c.LineGoroutinesPeak, s.Line.Goroutines)
		c.FeedGoroutinesPeak = max(c.FeedGoroutinesPeak, s.Feed.Goroutines)
		c.LineSelectionsPeak[LineProcess] = max(c.LineSelectionsPeak[LineProcess], s.Line.Selections)
		c.LineConsumerLagWorst = max(c.LineConsumerLagWorst, s.Line.ConsumerLag)
		c.CatalogAgeWorstS = max(c.CatalogAgeWorstS, s.CatalogAge.Seconds())
		c.RedisUsedMemoryPeakMiB = max(c.RedisUsedMemoryPeakMiB, s.RedisUsedMemoryBytes/MiB)
		c.LineWatchdogStalls = max(c.LineWatchdogStalls, s.Line.WatchdogStalls)
		c.FeedWatchdogStalls = max(c.FeedWatchdogStalls, s.Feed.WatchdogStalls)
	}
	// RedisUsedMemoryAtStartMiB is set by the chain before the samples are
	// read.
	c.RedisUsedMemoryGrowthMiB = c.RedisUsedMemoryPeakMiB - c.RedisUsedMemoryAtStartMiB

	var lineOK, feedOK bool
	c.LineMemory, lineOK = lineMemory.result(run)
	c.FeedMemory, feedOK = feedMemory.result(run)
	if !lineOK || !feedOK {
		return fmt.Errorf("%d and %d samples of the memory of line-service and feed-simulator in a run of %s: too few in their last two thirds to tell a slope",
			lineMemory.samplesWith(), feedMemory.samplesWith(), run)
	}
	var err error
	if c.LineGoroutinesSlopePerMin, _, err = goroutineSlope(lineGoroutines, run); err != nil {
		return fmt.Errorf("line-service: %w", err)
	}
	if c.FeedGoroutinesSlopePerMin, _, err = goroutineSlope(feedGoroutines, run); err != nil {
		return fmt.Errorf("feed-simulator: %w", err)
	}
	return nil
}
