package report

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// serviceOverTime writes a row for every sample of wallet-service. The table
// is always there: a run that crashed is read by what its last samples show.
func serviceOverTime(b *strings.Builder, samples []measure.Sample) {
	b.WriteString("\n## Service over time\n\n")
	tableHead(b, "Time, s", "RSS, MiB", "Goroutines", "Violations", "Last ledger check, s ago", "Pools in use",
		"Outbox pending", "Oldest pending, s", "Consumer lag", "Line lag, s", "Selections")
	for _, s := range samples {
		var pools []string
		for _, name := range slices.Sorted(maps.Keys(s.Pools)) {
			pools = append(pools, fmt.Sprintf("%s %s of %s", name, measure.Format(s.Pools[name].Acquired), measure.Format(s.Pools[name].Max)))
		}
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			measure.Format(math.Round(s.At.Seconds())), measure.Format(s.RSSBytes/measure.MiB), measure.Format(s.Goroutines),
			measure.Format(s.Violations), measure.Format(s.ReconcileAge.Seconds()), strings.Join(pools, ", "),
			measure.Format(s.OutboxPending), measure.Format(s.OutboxAge.Seconds()), measure.Format(s.ConsumerLag),
			measure.Format(s.ProjectionLag.Seconds()), measure.Format(s.LineSelections))
	}
}

// chainOverTime writes a row for every line-service, feed-simulator and
// stand Redis sample.
func chainOverTime(b *strings.Builder, samples []measure.ChainSample) {
	if len(samples) == 0 {
		return
	}
	b.WriteString("\n## Chain over time\n\n")
	tableHead(b, "Time, s", "Line RSS, MiB", "Line goroutines", "Selections", "Consumer lag", "Catalog age, s",
		"Line stalls", "Feed RSS, MiB", "Feed goroutines", "Feed stalls", "Redis, MiB")
	for _, s := range samples {
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			measure.Format(math.Round(s.At.Seconds())), measure.Format(s.Line.RSSBytes/measure.MiB), measure.Format(s.Line.Goroutines),
			measure.Format(s.Line.Selections), measure.Format(s.Line.ConsumerLag), measure.Format(s.CatalogAge.Seconds()),
			measure.Format(s.Line.WatchdogStalls), measure.Format(s.Feed.RSSBytes/measure.MiB), measure.Format(s.Feed.Goroutines),
			measure.Format(s.Feed.WatchdogStalls), measure.Format(s.RedisUsedMemoryBytes/measure.MiB))
	}
}

// siteOverTime writes a row for every sample of the site, so that a step of
// its memory is placed in the heap of V8 or outside it without reading the
// JSON. Linux reads no footprint: a dash, where a 0 would read as measured.
func siteOverTime(b *strings.Builder, samples []measure.ChainSample) {
	if !slices.ContainsFunc(samples, func(s measure.ChainSample) bool { return s.Site != nil }) {
		return
	}
	b.WriteString("\n## Site over time\n\n")
	tableHead(b, "Time, s", "Footprint, MiB", "RSS, MiB", "Heap allocated, MiB", "Live heap, MiB", "New space, MiB", "External, MiB", "Malloced, MiB")
	for _, s := range samples {
		site := s.Site
		if site == nil {
			continue
		}
		footprint := "-"
		if site.FootprintBytes > 0 {
			footprint = measure.Format(site.FootprintBytes / measure.MiB)
		}
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n",
			measure.Format(math.Round(s.At.Seconds())), footprint, measure.Format(site.RSSBytes/measure.MiB),
			measure.Format(site.HeapTotalBytes/measure.MiB), measure.Format(site.HeapAfterMajorGCBytes/measure.MiB),
			measure.Format(site.HeapSpaceBytes[measure.NewSpace]/measure.MiB), measure.Format(site.ExternalBytes/measure.MiB),
			measure.Format(site.MallocedBytes/measure.MiB))
	}
}
