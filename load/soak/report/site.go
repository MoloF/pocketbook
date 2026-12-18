package report

import (
	"fmt"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// siteSection writes what the site and web-proxy came to: the pages they
// answered, the heaps of V8, the memory outside them and the delay of the
// event loop.
func siteSection(b *strings.Builder, site *measure.SiteOutcome) {
	if site == nil {
		return
	}
	b.WriteString("\n## The site and web-proxy\n\n")
	tableHead(b, "What", "Value")
	if site.Pages > 0 {
		fmt.Fprintf(b, "| Pages asked through web-proxy, both brands | %s |\n", measure.Format(site.Pages))
		fmt.Fprintf(b, "| Time to the first byte p50 / p95 / p99 / worst | %s / %s / %s / %s ms |\n",
			measure.Format(site.TTFBMs.P50), measure.Format(site.TTFBMs.P95), measure.Format(site.TTFBMs.P99), measure.Format(site.TTFBMs.Worst))
		fmt.Fprintf(b, "| Pages answered 5xx | %s%% |\n", measure.Format(site.ServerErrorShare*100))
	}
	memoryRows(b, "the site", "Live heap of the site, after a major GC", site.MemoryOutcome)
	fmt.Fprintf(b, "| Heap of V8 in use at the samples, a sawtooth of its young generation, no budget | slope %s MiB/min, peak %s MiB |\n",
		measure.Format(site.HeapUsedSlopeMiBPerMin), measure.Format(site.HeapUsedPeakMiB))
	fmt.Fprintf(b, "| Readings of the live heap in the last two thirds, one a major GC at most | %d |\n", site.LiveHeapReadings)
	fmt.Fprintf(b, "| Delay of the event loop over the run, p99 / worst, each at most | %s / %s ms |\n",
		measure.Format(site.LoopDelayP99Ms), measure.Format(site.LoopDelayWorstMs))
	fmt.Fprintf(b, "| Memory outside the heap of V8: external, malloc of V8 | slope %s and %s MiB/min, peak %s and %s MiB |\n",
		measure.Format(site.ExternalSlopeMiBPerMin), measure.Format(site.MallocedSlopeMiBPerMin),
		measure.Format(site.ExternalPeakMiB), measure.Format(site.MallocedPeakMiB))
	fmt.Fprintf(b, "| Heap of V8 allocated, in use or not, no budget | slope %s MiB/min, peak %s MiB |\n",
		measure.Format(site.HeapTotalSlopeMiBPerMin), measure.Format(site.HeapTotalPeakMiB))
	fmt.Fprintf(b, "| New space of V8, its young generation, highest in a sample, no budget | %s MiB |\n", measure.Format(site.NewSpacePeakMiB))
	fmt.Fprintf(b, "| Memory judged outside the heap of V8, less the pages of the heap touched, no budget | slope %s MiB/min, peak %s MiB |\n",
		measure.Format(site.OutsideHeapSlopeMiBPerMin), measure.Format(site.OutsideHeapPeakMiB))
	fmt.Fprintf(b, "| Watchdog stalls | %s |\n", measure.Format(site.WatchdogStalls))
	fmt.Fprintf(b, "| Age of the catalog of the site, worst | %s s |\n", measure.Format(site.CatalogAgeWorstS))
	fmt.Fprintf(b, "| Memory of web-proxy | slope %s MiB/min, peak %s MiB |\n",
		measure.Format(site.ProxyMemorySlopeMiBPerMin), measure.Format(site.ProxyMemoryPeakMiB))
	b.WriteString("\nThe live heap of the site is the heap of V8 in use right after its last major\n")
	b.WriteString("GC, which its budget judges; its limit is --max-old-space-size 256 MiB. A step\n")
	b.WriteString("of the memory outside the heap while the heap V8 allocated stays flat is the\n")
	b.WriteString("allocator's, a step of that heap is V8's; the site over time shows each sample.\n")
}
