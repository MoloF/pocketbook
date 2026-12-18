package report

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// chainSection writes what the feed chain came to: the updates of the feed,
// the states and copies of the line, and the catalog beside them.
func chainSection(b *strings.Builder, chain *measure.ChainOutcome) {
	if chain == nil {
		return
	}
	b.WriteString("\n## Chain\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Seed of the feed | %d |\n", chain.Seed)
	fmt.Fprintf(b, "| Updates of odds read from feed.odds | %d, %d inside the load, %s%% of the target rate |\n",
		chain.UpdatesSeen, chain.UpdatesInWindow, measure.Format(chain.FeedRateShare*100))
	fmt.Fprintf(b, "| States of the line read from line.odds | %d, and %d tombstones |\n", chain.StatesSeen, chain.Tombstones)
	fmt.Fprintf(b, "| Feed to line latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(chain.LatencyMs.P50), measure.Format(chain.LatencyMs.P95), measure.Format(chain.LatencyMs.P99), measure.Format(chain.LatencyMs.Worst))
	fmt.Fprintf(b, "| Updates lost | %d, %d excused by the close of their market, %d still on their way |\n",
		chain.UpdatesLost, chain.UpdatesExcused, chain.UpdatesInFlight)
	fmt.Fprintf(b, "| Versions of the line that did not count up | %d |\n", chain.VersionRegressions)
	if chain.FirstProblem != "" {
		fmt.Fprintf(b, "| First problem of the chain | %s |\n", chain.FirstProblem)
	}
	for _, name := range slices.Sorted(maps.Keys(chain.LineSelectionsPeak)) {
		fmt.Fprintf(b, "| Selections of the line of %s, highest in a sample | %s |\n", name, measure.Format(chain.LineSelectionsPeak[name]))
	}
	for _, name := range slices.Sorted(maps.Keys(chain.RestoreS)) {
		fmt.Fprintf(b, "| Time %s took to open | %s s |\n", name, measure.Format(chain.RestoreS[name]))
	}
	fmt.Fprintf(b, "| Lag of the consumer of the feed, highest in a sample | %s |\n", measure.Format(chain.LineConsumerLagWorst))
	fmt.Fprintf(b, "| Age of the last sync of the catalog, oldest in a sample | %s s |\n", measure.Format(chain.CatalogAgeWorstS))
	fmt.Fprintf(b, "| Mismatches of the catalog in Redis | %d, %d matches still settling |\n", chain.CatalogMismatches, chain.CatalogSettling)
	if len(chain.Mismatches) > 0 {
		fmt.Fprintf(b, "| First mismatch | %s |\n", chain.Mismatches[0])
	}
	fmt.Fprintf(b, "| Memory of the Redis of the stand: at the start, highest in a sample, growth | %s MiB, %s MiB, %s MiB |\n",
		measure.Format(chain.RedisUsedMemoryAtStartMiB), measure.Format(chain.RedisUsedMemoryPeakMiB), measure.Format(chain.RedisUsedMemoryGrowthMiB))
	kafkaLogRow(b, chain.KafkaLog)
	fmt.Fprintf(b, "| Keys the run left in Redis, the names of the history | %s for %d selections of %d matches of the line: %s beyond one each |\n",
		measure.Format(chain.RedisKeysAdded), chain.LineSelections.Selections, chain.LineSelections.Matches, measure.Format(chain.LineNamesKeysEnd))
	fmt.Fprintf(b, "| Selections and matches of the run without their names through BFF | %d |\n", chain.LineNamesMissing)
	memoryRows(b, "line-service", "Heap in use of line-service", chain.LineMemory)
	fmt.Fprintf(b, "| Goroutines of line-service | slope %s per minute, peak %s |\n",
		measure.Format(chain.LineGoroutinesSlopePerMin), measure.Format(chain.LineGoroutinesPeak))
	memoryRows(b, "feed-simulator", "Heap in use of feed-simulator", chain.FeedMemory)
	fmt.Fprintf(b, "| Goroutines of feed-simulator | slope %s per minute, peak %s |\n",
		measure.Format(chain.FeedGoroutinesSlopePerMin), measure.Format(chain.FeedGoroutinesPeak))
	fmt.Fprintf(b, "| Watchdog stalls of line-service, of feed-simulator | %s, %s |\n",
		measure.Format(chain.LineWatchdogStalls), measure.Format(chain.FeedWatchdogStalls))
	chainScenario(b)
}

// kafkaLogRow writes how the stand's Kafka log changed over the run, by
// Kafka's own count, and the topics that grew most. A log the broker did not
// report has no row: the report's notes say why.
func kafkaLogRow(b *strings.Builder, growth *measure.KafkaLogGrowth) {
	if growth == nil {
		return
	}
	topics := "none grew"
	if len(growth.TopTopics) > 0 {
		grown := make([]string, 0, len(growth.TopTopics))
		for _, topic := range growth.TopTopics {
			grown = append(grown, topic.Topic+" "+measure.Format(topic.GrowthMiB)+" MiB")
		}
		topics = strings.Join(grown, ", ")
	}
	fmt.Fprintf(b, "| Kafka log on the stand: at the start, at the end, growth; the topics that grew most | %s MiB, %s MiB, %s MiB; %s |\n",
		measure.Format(growth.AtStartMiB), measure.Format(growth.AtEndMiB), measure.Format(growth.GrowthMiB), topics)
}

// chainScenario tells how line latency is counted, when an update is lost
// and what the run's end demands of the line.
func chainScenario(b *strings.Builder) {
	b.WriteString("\nThe latency of the line runs from the timestamp of an OddsReceived to that of\n")
	b.WriteString("the first LineUpdated which carries its version of the feed; only the updates\n")
	b.WriteString("sent during the load are counted. An update of a version newer than every\n")
	b.WriteString("earlier one of its selection that reaches no state within 30 s is lost, unless\n")
	b.WriteString("its market was closed less than 5 s after it was sent: the line drops the odds\n")
	b.WriteString("of a closed market, and the odds and the results travel on two topics. At the\n")
	b.WriteString("end the feed is stopped, the markets it kept live close, and the catalog in\n")
	b.WriteString("Redis is compared with the line, match by match and market by market; a match\n")
	b.WriteString("the harness has just read a message about is left to settle, because the\n")
	b.WriteString("catalog follows the line by up to one sync. Then both copies of the line have\n")
	b.WriteString("to empty: the tombstones of the closed markets are what bounds their memory.\n")
	b.WriteString("The Kafka log is the broker's own count of the bytes in its segments, read as\n")
	b.WriteString("the chain starts and once every service has stopped; no budget judges it. Its\n")
	b.WriteString("growth is the net change: what retention and compaction removed during the\n")
	b.WriteString("run is subtracted, so on a stand an earlier run left hours before it can be\n")
	b.WriteString("zero or negative.\n")
}
