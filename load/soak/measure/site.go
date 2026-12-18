package measure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// SiteProcess is the server of the site, as the report and the checks per
// process name it. It is a long-lived process of Node, started after BFF,
// which it reads the catalog and the brands from; k6 loads its pages through
// web-proxy, whose memory is read beside it.
const SiteProcess = "site"

// NewSpace is the young generation of V8 among the spaces of its heap: the
// space its minor GCs empty, which V8 grows under load.
const NewSpace = "new_space"

// SiteScraped is a sample of the site: what its /metrics says, its
// footprint read apart, and the memory of web-proxy, which serves its pages.
type SiteScraped struct {
	RSSBytes       float64 `json:"rss_bytes"`
	FootprintBytes float64 `json:"footprint_bytes"`
	// HeapUsedBytes is the heap of V8 in use at the scrape, a sawtooth of
	// its young generation; HeapAfterMajorGCBytes is the heap right after
	// its last major GC, the live heap, 0 before the first.
	HeapUsedBytes         float64 `json:"heap_used_bytes"`
	HeapAfterMajorGCBytes float64 `json:"heap_after_major_gc_bytes"`
	// HeapTotalBytes is the heap V8 allocated, in use or not, and
	// HeapPhysicalBytes the pages of it the process touched, the part its
	// footprint and its RSS count. HeapSpaceBytes is the heap allocated by
	// space, under the names V8 gives the spaces.
	HeapTotalBytes    float64            `json:"heap_total_bytes"`
	HeapPhysicalBytes float64            `json:"heap_physical_bytes"`
	HeapSpaceBytes    map[string]float64 `json:"heap_space_bytes"`
	// The memory outside the heap of V8: external, the ArrayBuffers in it,
	// and what V8 took with malloc.
	ExternalBytes     float64 `json:"external_bytes"`
	ArrayBuffersBytes float64 `json:"array_buffers_bytes"`
	MallocedBytes     float64 `json:"malloced_bytes"`
	// LoopDelay is the event loop delay histogram since the site's
	// start: cumulative counts by upper bound, as /metrics gives them.
	// Nothing resets it; a run takes its own window.
	LoopDelay []HistogramBucket `json:"loop_delay"`
	// LoopDelayMaxSeconds is the greatest delay of the loop since the start
	// of the site, exact where a bucket only bounds it.
	LoopDelayMaxSeconds float64 `json:"loop_delay_max_seconds"`
	WatchdogStalls      float64 `json:"watchdog_stalls"`
	CatalogAgeSeconds   float64 `json:"catalog_age_seconds"`
	ProxyMemoryBytes    float64 `json:"proxy_memory_bytes"`
}

// ScrapeSite reads the state of the server of the site from its /metrics.
func ScrapeSite(ctx context.Context, client *http.Client, metricsURL string) (SiteScraped, error) {
	response, err := harness.Get(ctx, client, metricsURL)
	if err != nil {
		return SiteScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseSiteMetrics(response.Body)
}

// parseSiteMetrics takes the gauges the harness follows of the site out of
// its /metrics (web/site/server/metrics.ts). Every one must be there.
func parseSiteMetrics(body io.Reader) (SiteScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return SiteScraped{}, err
	}
	var state SiteScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"site_resident_memory_bytes", &state.RSSBytes},
		{"site_heap_used_bytes", &state.HeapUsedBytes},
		{"site_heap_used_after_major_gc_bytes", &state.HeapAfterMajorGCBytes},
		{"site_heap_total_bytes", &state.HeapTotalBytes},
		{"site_heap_physical_bytes", &state.HeapPhysicalBytes},
		{"site_external_memory_bytes", &state.ExternalBytes},
		{"site_array_buffers_bytes", &state.ArrayBuffersBytes},
		{"site_malloced_memory_bytes", &state.MallocedBytes},
		{"site_catalog_age_seconds", &state.CatalogAgeSeconds},
		{"site_event_loop_delay_max_seconds", &state.LoopDelayMaxSeconds},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return SiteScraped{}, err
		}
	}
	stalls := families["web_watchdog_stalls_total"]
	if stalls == nil || len(stalls.GetMetric()) != 1 || stalls.GetMetric()[0].GetCounter() == nil {
		return SiteScraped{}, errors.New("/metrics has no counter web_watchdog_stalls_total")
	}
	state.WatchdogStalls = stalls.GetMetric()[0].GetCounter().GetValue()
	spaces := families["site_heap_space_size_bytes"]
	state.HeapSpaceBytes = byLabel(spaces, "space", gaugeValue)
	// A young generation V8 renamed would read 0, not be missed.
	if _, found := state.HeapSpaceBytes[NewSpace]; spaces.GetType() != dto.MetricType_GAUGE || !found {
		return SiteScraped{}, fmt.Errorf("/metrics has no gauge site_heap_space_size_bytes{space=%q}", NewSpace)
	}
	if state.LoopDelay, err = histogramOf(families, "site_event_loop_delay_seconds"); err != nil {
		return SiteScraped{}, err
	}
	return state, nil
}

// loopBeyondMs is the delay a run reports when one was beyond the last
// bound of the histogram, 30 s: a minute, past every budget.
const loopBeyondMs = 60_000

// ProxyMemory reads the memory of the container web-proxy, as docker stats
// gives it: "12.5MiB / 7.75GiB".
func ProxyMemory(ctx context.Context, composeFile, envFile string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	id, err := standContainer(ctx, composeFile, envFile, "web-proxy")
	if err != nil {
		return 0, err
	}
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", id).Output()
	if err != nil {
		return 0, fmt.Errorf("read the memory of web-proxy: %w", err)
	}
	return parseMemUsage(string(out))
}

// SitePages is what k6 measured of the pages of the site (load/site.js).
type SitePages struct {
	Pages      float64 `json:"pages"`
	ServerErrs float64 `json:"server_errors"`
	TTFBMs     Latency `json:"ttfb_ms"`
}

// ReadSitePages reads the summary load/site.js wrote.
func ReadSitePages(path string) (SitePages, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return SitePages{}, fmt.Errorf("read the summary of the pages of the site: %w", err)
	}
	var pages SitePages
	if err := json.Unmarshal(data, &pages); err != nil {
		return SitePages{}, fmt.Errorf("read the summary of the pages of the site: %w", err)
	}
	if pages.Pages == 0 {
		return SitePages{}, errors.New("k6 asked no page of the site")
	}
	return pages, nil
}

// SiteOutcome is what a run measured of the site and of web-proxy. Its
// heap is the live heap, read after the major GCs of V8.
type SiteOutcome struct {
	MemoryOutcome
	V8HeapOutcome
	// The heap in use at the samples, a sawtooth of the young generation
	// whose slope swings by a few MiB a minute with the phase the samples
	// fall in: shown, not judged. LiveHeapReadings counts the samples of
	// the last two thirds that bring a new reading of the live heap, one
	// for each major GC between two samples at the most.
	HeapUsedSlopeMiBPerMin float64 `json:"heap_used_slope_mib_per_min"`
	HeapUsedPeakMiB        float64 `json:"heap_used_peak_mib"`
	LiveHeapReadings       int     `json:"live_heap_readings"`
	TTFBMs                 Latency `json:"ttfb_ms"`
	// ServerErrorShare is the share of the pages k6 got a 5xx for.
	ServerErrorShare float64 `json:"server_error_share"`
	Pages            float64 `json:"pages"`
	// LoopDelayP99Ms and LoopDelayWorstMs are the event loop's delay p99 and
	// worst over the run's samples: the p99 at most a histogram bucket's
	// bound, the worst the lesser of that bound and the site's greatest
	// delay.
	LoopDelayP99Ms   float64 `json:"loop_delay_p99_ms"`
	LoopDelayWorstMs float64 `json:"loop_delay_worst_ms"`
	WatchdogStalls   float64 `json:"watchdog_stalls"`
	CatalogAgeWorstS float64 `json:"catalog_age_worst_s"`
	// The memory of web-proxy: its slope over the last two thirds of the
	// run and its peak.
	ProxyMemorySlopeMiBPerMin float64 `json:"proxy_memory_slope_mib_per_min"`
	ProxyMemoryPeakMiB        float64 `json:"proxy_memory_peak_mib"`
	// The memory of the site outside the heap of V8, with no budget: the
	// slope tells growth of native memory from growth of the heap.
	ExternalSlopeMiBPerMin float64 `json:"external_slope_mib_per_min"`
	ExternalPeakMiB        float64 `json:"external_peak_mib"`
	MallocedSlopeMiBPerMin float64 `json:"malloced_slope_mib_per_min"`
	MallocedPeakMiB        float64 `json:"malloced_peak_mib"`
}

// V8HeapOutcome is the heap V8 allocated for the site over a run and the
// memory judged outside it, with no budget: a step outside the heap while
// the heap stays flat is the allocator's, a step of the heap is V8's. The
// slopes are over the last two thirds of the run, the peaks over all of it.
type V8HeapOutcome struct {
	HeapTotalSlopeMiBPerMin float64 `json:"heap_total_slope_mib_per_min"`
	HeapTotalPeakMiB        float64 `json:"heap_total_peak_mib"`
	// NewSpacePeakMiB is the young generation at its largest.
	NewSpacePeakMiB float64 `json:"new_space_peak_mib"`
	// The memory judged, the footprint on macOS and the RSS on Linux, less
	// the pages of the heap the site touched.
	OutsideHeapSlopeMiBPerMin float64 `json:"outside_heap_slope_mib_per_min"`
	OutsideHeapPeakMiB        float64 `json:"outside_heap_peak_mib"`
}

// v8HeapTrack gathers the heap V8 allocated for the site and the memory
// judged outside it over the samples of a run.
type v8HeapTrack struct {
	total, outside []point
	outcome        V8HeapOutcome
}

func (t *v8HeapTrack) add(at time.Duration, reading memoryReading, site *SiteScraped) {
	total := site.HeapTotalBytes / MiB
	t.total = append(t.total, point{at: at, value: total})
	t.outcome.HeapTotalPeakMiB = max(t.outcome.HeapTotalPeakMiB, total)
	t.outcome.NewSpacePeakMiB = max(t.outcome.NewSpacePeakMiB, site.HeapSpaceBytes[NewSpace]/MiB)
	// The memory judged holds the pages of the heap the process touched,
	// not all V8 allocated, so those pages are what is taken off it.
	if judged, ok := reading.judged(); ok {
		outside := judged - site.HeapPhysicalBytes/MiB
		t.outside = append(t.outside, point{at: at, value: outside})
		t.outcome.OutsideHeapPeakMiB = max(t.outcome.OutsideHeapPeakMiB, outside)
	}
}

func (t *v8HeapTrack) result(run time.Duration) V8HeapOutcome {
	o := t.outcome
	o.HeapTotalSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.total, run))
	o.OutsideHeapSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.outside, run))
	return o
}

// MinLiveHeapReadings is the fewest live heap readings that judge its slope.
// A stopped gauge reads flat, and a flat slope would pass.
const MinLiveHeapReadings = 10

// Site takes the site's outcome out of a run's samples, and out of the
// pages k6 asked when it asked some.
func Site(samples []ChainSample, run time.Duration, pages *SitePages) (*SiteOutcome, error) {
	var o SiteOutcome
	var memory memoryTrack
	var v8Heap v8HeapTrack
	var proxy, external, malloced, heapUsed []point
	var first, last *SiteScraped
	for _, s := range samples {
		if s.Site == nil {
			continue
		}
		if s.At >= run/3 && last != nil && s.Site.HeapAfterMajorGCBytes != last.HeapAfterMajorGCBytes {
			o.LiveHeapReadings++
		}
		if first == nil {
			first = s.Site
		}
		last = s.Site
		reading := memoryReading{rss: s.Site.RSSBytes, footprint: s.Site.FootprintBytes, heap: s.Site.HeapAfterMajorGCBytes}
		memory.add(s.At, reading)
		v8Heap.add(s.At, reading, s.Site)
		heapUsed = append(heapUsed, point{at: s.At, value: s.Site.HeapUsedBytes / MiB})
		o.HeapUsedPeakMiB = max(o.HeapUsedPeakMiB, s.Site.HeapUsedBytes/MiB)
		external = append(external, point{at: s.At, value: s.Site.ExternalBytes / MiB})
		malloced = append(malloced, point{at: s.At, value: s.Site.MallocedBytes / MiB})
		o.ExternalPeakMiB = max(o.ExternalPeakMiB, s.Site.ExternalBytes/MiB)
		o.MallocedPeakMiB = max(o.MallocedPeakMiB, s.Site.MallocedBytes/MiB)
		o.WatchdogStalls = max(o.WatchdogStalls, s.Site.WatchdogStalls)
		o.CatalogAgeWorstS = max(o.CatalogAgeWorstS, s.Site.CatalogAgeSeconds)
		if s.Site.ProxyMemoryBytes > 0 {
			proxy = append(proxy, point{at: s.At, value: s.Site.ProxyMemoryBytes / MiB})
			o.ProxyMemoryPeakMiB = max(o.ProxyMemoryPeakMiB, s.Site.ProxyMemoryBytes/MiB)
		}
	}
	var ok bool
	if o.MemoryOutcome, ok = memory.result(run); !ok {
		return nil, fmt.Errorf("%d samples of the memory of the site in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	o.V8HeapOutcome = v8Heap.result(run)
	o.ProxyMemorySlopeMiBPerMin, _ = theilSen(lastTwoThirds(proxy, run))
	o.ExternalSlopeMiBPerMin, _ = theilSen(lastTwoThirds(external, run))
	o.MallocedSlopeMiBPerMin, _ = theilSen(lastTwoThirds(malloced, run))
	o.HeapUsedSlopeMiBPerMin, _ = theilSen(lastTwoThirds(heapUsed, run))
	if first != nil {
		o.LoopDelayP99Ms, o.LoopDelayWorstMs = boundsMs(first.LoopDelay, last.LoopDelay, loopBeyondMs)
		// The worst delay's bucket bounds it within three times. The
		// site's greatest delay since its start is exact, but counts
		// the start too, before the first sample. The lesser of the
		// two still bounds the run's worst, and equals it whenever
		// the site's worst delay came in the run.
		o.LoopDelayWorstMs = min(o.LoopDelayWorstMs, last.LoopDelayMaxSeconds*1000)
		// A p99 bucket bound can exceed the exact worst; cap it.
		o.LoopDelayP99Ms = min(o.LoopDelayP99Ms, o.LoopDelayWorstMs)
	}
	if pages != nil {
		o.Pages, o.TTFBMs = pages.Pages, pages.TTFBMs
		o.ServerErrorShare = pages.ServerErrs / pages.Pages
	}
	return &o, nil
}
