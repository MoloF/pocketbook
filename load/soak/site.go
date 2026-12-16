package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// The server of the site in a run (MEC-WEB, «Выдержка»). It is a
// long-lived process of Node, so a run with bets starts it after BFF, which
// it reads the catalog and the brands from, and judges it as the services:
// its memory — footprint on macOS, RSS elsewhere — and the heap of V8 by
// their slopes and peaks, the delay of its event loop, its watchdog and the
// age of its catalog. k6 loads its pages through web-proxy with the hosts
// of both brands (load/site.js), which gives the time to the first byte
// and the share of 5xx; the memory of web-proxy is read beside it.

const (
	siteProcess = "site"
	// siteStartTimeout is how long the site may take to read its first
	// catalog from BFF and answer its /healthz.
	siteStartTimeout = 30 * time.Second
	// siteHeapLimitMiB is --max-old-space-size of the site (MEC-WEB).
	siteHeapLimitMiB = 256
	// siteNice is the niceness the site and the k6 of its pages run at. On
	// the stand they share the CPUs with the chain, which would run on
	// other machines in production: they take what the chain leaves idle,
	// and their own budgets bear the contention (MEC-WEB, «Выдержка»).
	// Plain nice, not SCHED_IDLE: under load the site still gets a share,
	// and its watchdog does not starve.
	siteNice = 10
	// e2eTimeout is the longest the end-to-end tests may run: above the
	// globalTimeout of Playwright, 15 minutes, so that Playwright reports
	// its own timeout first, and within the 45 minutes of the job web-e2e.
	e2eTimeout = 17 * time.Minute
)

// siteBrandHosts are the hosts of the brands of the stand the pages are
// asked with (deploy/compose/wallet/brands.sql).
var siteBrandHosts = []string{"brand-a.localhost", "brand-b.localhost"}

// siteRun is the server of the site in a run.
type siteRun struct {
	child      *child
	log        string
	metricsURL string
}

// siteEnv is the environment of the site: its addresses — every interface,
// for web-proxy and Prometheus in their containers — BFF, and the demo
// top-up, which BFF of a run has (its dev profile). Nothing else of the
// environment of the harness reaches it: it has no secret to know.
func siteEnv(cfg config, bffURL string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"SITE_HTTP_ADDR=" + cfg.SiteAddr,
		"SITE_ADMIN_ADDR=" + cfg.SiteAdminAddr,
		"SITE_BFF_URL=" + bffURL,
		"SITE_DEMO_DEPOSITS=true",
		"SITE_SHUTDOWN_TIMEOUT=" + serviceShutdown.String(),
	}
}

// startSite starts the site, which the build of `make load` and `make e2e`
// made, and waits for its first catalog.
func startSite(ctx context.Context, cfg config, client *http.Client, base, bffURL string, logger *log.Logger) (*siteRun, error) {
	adminURL, err := localURL(cfg.SiteAdminAddr)
	if err != nil {
		return nil, err
	}
	if answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, fmt.Errorf("something already answers at %s: stop the site running there", adminURL)
	}
	s := &siteRun{log: base + "-site.log", metricsURL: adminURL + "/metrics"}
	args := []string{"--max-old-space-size=" + strconv.Itoa(siteHeapLimitMiB), cfg.SitePath}
	if s.child, err = startNiceChild(s.log, stopGrace, siteEnv(cfg, bffURL), cfg.NodePath, args...); err != nil {
		return nil, err
	}
	if err := waitReady(ctx, client, s.child, siteProcess, adminURL+"/healthz", siteStartTimeout); err != nil {
		s.child.halt()
		return nil, fmt.Errorf("%w; its log is %s", err, s.log)
	}
	logger.Printf("the site is up on %s and %s, its log is %s", cfg.SiteAddr, cfg.SiteAdminAddr, s.log)
	return s, nil
}

// siteScraped is a sample of the site: what its /metrics says, its
// footprint read apart, and the memory of web-proxy, which serves its pages.
type siteScraped struct {
	RSSBytes       float64 `json:"rss_bytes"`
	FootprintBytes float64 `json:"footprint_bytes"`
	// HeapUsedBytes is the heap of V8 in use at the scrape, a sawtooth of
	// its young generation; HeapAfterMajorGCBytes is the heap right after
	// its last major GC, the live heap, 0 before the first.
	HeapUsedBytes         float64 `json:"heap_used_bytes"`
	HeapAfterMajorGCBytes float64 `json:"heap_after_major_gc_bytes"`
	// The memory outside the heap of V8: external, the ArrayBuffers in it,
	// and what V8 took with malloc.
	ExternalBytes     float64 `json:"external_bytes"`
	ArrayBuffersBytes float64 `json:"array_buffers_bytes"`
	MallocedBytes     float64 `json:"malloced_bytes"`
	// LoopDelay is the histogram of the delay of the event loop since the
	// start of the site: cumulative counts by upper bound, as /metrics
	// gives them. Nothing resets it; a run takes its own window.
	LoopDelay []loopBucket `json:"loop_delay"`
	// LoopDelayMaxSeconds is the greatest delay of the loop since the start
	// of the site, exact where a bucket only bounds it.
	LoopDelayMaxSeconds float64 `json:"loop_delay_max_seconds"`
	WatchdogStalls      float64 `json:"watchdog_stalls"`
	CatalogAgeSeconds   float64 `json:"catalog_age_seconds"`
	ProxyMemoryBytes    float64 `json:"proxy_memory_bytes"`
}

func scrapeSite(ctx context.Context, client *http.Client, metricsURL string) (siteScraped, error) {
	response, err := get(ctx, client, metricsURL)
	if err != nil {
		return siteScraped{}, err
	}
	defer func() { _ = response.Body.Close() }()
	return parseSiteMetrics(response.Body)
}

// parseSiteMetrics takes the gauges the harness follows of the site out of
// its /metrics (web/site/server/metrics.ts). Every one must be there.
func parseSiteMetrics(body io.Reader) (siteScraped, error) {
	families, err := metricFamilies(body)
	if err != nil {
		return siteScraped{}, err
	}
	var state siteScraped
	for _, read := range []struct {
		name string
		into *float64
	}{
		{"site_resident_memory_bytes", &state.RSSBytes},
		{"site_heap_used_bytes", &state.HeapUsedBytes},
		{"site_heap_used_after_major_gc_bytes", &state.HeapAfterMajorGCBytes},
		{"site_external_memory_bytes", &state.ExternalBytes},
		{"site_array_buffers_bytes", &state.ArrayBuffersBytes},
		{"site_malloced_memory_bytes", &state.MallocedBytes},
		{"site_catalog_age_seconds", &state.CatalogAgeSeconds},
		{"site_event_loop_delay_max_seconds", &state.LoopDelayMaxSeconds},
	} {
		if *read.into, err = gauge(families, read.name); err != nil {
			return siteScraped{}, err
		}
	}
	stalls := families["web_watchdog_stalls_total"]
	if stalls == nil || len(stalls.GetMetric()) != 1 || stalls.GetMetric()[0].GetCounter() == nil {
		return siteScraped{}, errors.New("/metrics has no counter web_watchdog_stalls_total")
	}
	state.WatchdogStalls = stalls.GetMetric()[0].GetCounter().GetValue()
	delay := families["site_event_loop_delay_seconds"]
	if delay == nil || len(delay.GetMetric()) != 1 || delay.GetMetric()[0].GetHistogram() == nil {
		return siteScraped{}, errors.New("/metrics has no histogram site_event_loop_delay_seconds")
	}
	histogram := delay.GetMetric()[0].GetHistogram()
	for _, bucket := range histogram.GetBucket() {
		state.LoopDelay = append(state.LoopDelay, loopBucket{UpperBound: bucket.GetUpperBound(), Count: float64(bucket.GetCumulativeCount())})
	}
	if n := len(state.LoopDelay); n == 0 || !math.IsInf(state.LoopDelay[n-1].UpperBound, 1) {
		state.LoopDelay = append(state.LoopDelay, loopBucket{UpperBound: math.Inf(1), Count: float64(histogram.GetSampleCount())})
	}
	return state, nil
}

// loopBucket is a bucket of the histogram of the delay of the loop: how
// many delays were at most UpperBound seconds.
type loopBucket struct {
	UpperBound float64 `json:"-"`
	Count      float64 `json:"count"`
}

// MarshalJSON writes the bound of +Inf as a string, which JSON can hold.
func (b loopBucket) MarshalJSON() ([]byte, error) {
	bound := strconv.FormatFloat(b.UpperBound, 'g', -1, 64)
	return json.Marshal(struct {
		Le    string  `json:"le"`
		Count float64 `json:"count"`
	}{bound, b.Count})
}

// loopBeyondMs is the delay a run reports when one was beyond the last
// bound of the histogram, 30 s: a minute, past every budget.
const loopBeyondMs = 60_000

// loopDelayOf takes the p99 and the worst of the delays of the loop between
// two readings of its histogram, in ms: each is the bound of the first
// bucket that holds that share of the delays, so at most that.
func loopDelayOf(first, last []loopBucket) (p99Ms, worstMs float64) {
	if len(first) != len(last) || len(last) == 0 {
		return 0, 0
	}
	total := last[len(last)-1].Count - first[len(first)-1].Count
	if total <= 0 {
		return 0, 0
	}
	boundMs := func(i int) float64 {
		if math.IsInf(last[i].UpperBound, 1) {
			return loopBeyondMs
		}
		return last[i].UpperBound * 1000
	}
	p99Ms, worstMs = -1, -1
	for i := range last {
		held := last[i].Count - first[i].Count
		if p99Ms < 0 && held >= 0.99*total {
			p99Ms = boundMs(i)
		}
		if worstMs < 0 && held >= total {
			worstMs = boundMs(i)
		}
	}
	return p99Ms, worstMs
}

// proxyMemory reads the memory of the container web-proxy, as docker stats
// gives it: "12.5MiB / 7.75GiB".
func proxyMemory(ctx context.Context, cfg config) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	id, err := exec.CommandContext(ctx, "docker", "compose", "--env-file", cfg.EnvFile, "--file", cfg.ComposeFile, "ps", "--quiet", "web-proxy").Output()
	if err != nil {
		return 0, fmt.Errorf("find the container web-proxy: %w", err)
	}
	if strings.TrimSpace(string(id)) == "" {
		return 0, errors.New("the container web-proxy is not running: run `make up`")
	}
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", strings.TrimSpace(string(id))).Output()
	if err != nil {
		return 0, fmt.Errorf("read the memory of web-proxy: %w", err)
	}
	return parseMemUsage(string(out))
}

var memUsagePattern = regexp.MustCompile(`^\s*([0-9.]+)\s*(B|KiB|MiB|GiB|kB|MB|GB)\s*/`)

// parseMemUsage reads the memory in use of docker stats in bytes.
func parseMemUsage(text string) (float64, error) {
	match := memUsagePattern.FindStringSubmatch(text)
	if match == nil {
		return 0, fmt.Errorf("docker stats gave %q, not a memory in use", strings.TrimSpace(text))
	}
	value, err := strconv.ParseFloat(match[1], 64)
	if err != nil {
		return 0, err
	}
	unit := map[string]float64{"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "kB": 1e3, "MB": 1e6, "GB": 1e9}[match[2]]
	return value * unit, nil
}

// sitePages is what k6 measured of the pages of the site (load/site.js).
type sitePages struct {
	Pages      float64 `json:"pages"`
	ServerErrs float64 `json:"server_errors"`
	TTFBMs     latency `json:"ttfb_ms"`
}

// readSitePages reads the summary load/site.js wrote.
func readSitePages(path string) (sitePages, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return sitePages{}, fmt.Errorf("read the summary of the pages of the site: %w", err)
	}
	var pages sitePages
	if err := json.Unmarshal(data, &pages); err != nil {
		return sitePages{}, fmt.Errorf("read the summary of the pages of the site: %w", err)
	}
	if pages.Pages == 0 {
		return sitePages{}, errors.New("k6 asked no page of the site")
	}
	return pages, nil
}

// siteK6Args runs load/site.js at the page rate of the profile for its
// duration, through web-proxy at proxyURL.
func siteK6Args(cfg config, p profile, proxyURL, summaryPath string) []string {
	return []string{
		"run", "--quiet", "--no-usage-report",
		"--env", "PROXY_URL=" + proxyURL,
		"--env", "HOSTS=" + strings.Join(siteBrandHosts, ","),
		"--env", "RATE=" + strconv.Itoa(p.SiteRate),
		"--env", "DURATION=" + time.Duration(p.Duration).String(),
		"--env", "SUMMARY=" + summaryPath,
		filepath.Join(filepath.Dir(cfg.ScriptPath), "site.js"),
	}
}

// siteOutcome is what a run measured of the site and of web-proxy. Its
// heap is the live heap, read after the major GCs of V8.
type siteOutcome struct {
	memoryOutcome
	// The heap in use at the samples, a sawtooth of the young generation
	// whose slope swings by a few MiB a minute with the phase the samples
	// fall in: shown, not judged. LiveHeapReadings counts the samples of
	// the last two thirds that bring a new reading of the live heap, one
	// for each major GC between two samples at the most.
	HeapUsedSlopeMiBPerMin float64 `json:"heap_used_slope_mib_per_min"`
	HeapUsedPeakMiB        float64 `json:"heap_used_peak_mib"`
	LiveHeapReadings       int     `json:"live_heap_readings"`
	TTFBMs                 latency `json:"ttfb_ms"`
	// ServerErrorShare is the share of the pages k6 got a 5xx for.
	ServerErrorShare float64 `json:"server_error_share"`
	Pages            float64 `json:"pages"`
	// LoopDelayP99Ms and LoopDelayWorstMs are the p99 and the worst of the
	// delay of the event loop over the samples of the run: the p99 at most
	// the bound of a bucket of its histogram, the worst the lesser of that
	// bound and the greatest delay of the site.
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

// minLiveHeapReadings is the fewest fresh readings of the live heap in the
// last two thirds of a run that tell its slope. A gauge that stopped — no
// observer of the GCs, or a kind of GC a later Node names otherwise — gives
// a flat series, whose slope of 0 would pass the budget unseen.
const minLiveHeapReadings = 10

// measureSite takes the outcome of the site out of the samples of a run,
// and the pages k6 asked when it asked some. judgeHeap is true when the
// profile has a budget for the slope of the heap: the run then fails if
// the live heap was read too few times to tell it.
func measureSite(samples []chainSample, run time.Duration, pages *sitePages, judgeHeap bool) (*siteOutcome, error) {
	var o siteOutcome
	var memory memoryTrack
	var proxy, external, malloced, heapUsed []point
	var first, last *siteScraped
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
		memory.add(s.At, memoryReading{rss: s.Site.RSSBytes, footprint: s.Site.FootprintBytes, heap: s.Site.HeapAfterMajorGCBytes})
		heapUsed = append(heapUsed, point{at: s.At, value: s.Site.HeapUsedBytes / bytesInMiB})
		o.HeapUsedPeakMiB = max(o.HeapUsedPeakMiB, s.Site.HeapUsedBytes/bytesInMiB)
		external = append(external, point{at: s.At, value: s.Site.ExternalBytes / bytesInMiB})
		malloced = append(malloced, point{at: s.At, value: s.Site.MallocedBytes / bytesInMiB})
		o.ExternalPeakMiB = max(o.ExternalPeakMiB, s.Site.ExternalBytes/bytesInMiB)
		o.MallocedPeakMiB = max(o.MallocedPeakMiB, s.Site.MallocedBytes/bytesInMiB)
		o.WatchdogStalls = max(o.WatchdogStalls, s.Site.WatchdogStalls)
		o.CatalogAgeWorstS = max(o.CatalogAgeWorstS, s.Site.CatalogAgeSeconds)
		if s.Site.ProxyMemoryBytes > 0 {
			proxy = append(proxy, point{at: s.At, value: s.Site.ProxyMemoryBytes / bytesInMiB})
			o.ProxyMemoryPeakMiB = max(o.ProxyMemoryPeakMiB, s.Site.ProxyMemoryBytes/bytesInMiB)
		}
	}
	var ok bool
	if o.memoryOutcome, ok = memory.result(run); !ok {
		return nil, fmt.Errorf("%d samples of the memory of the site in a run of %s: too few in its last two thirds to tell a slope", memory.samplesWith(), run)
	}
	if judgeHeap && o.LiveHeapReadings < minLiveHeapReadings {
		return nil, fmt.Errorf("%d fresh readings of the live heap of the site in the last two thirds of a run of %s, want at least %d to tell its slope: is site_heap_used_after_major_gc_bytes still updated after each major GC?", o.LiveHeapReadings, run, minLiveHeapReadings)
	}
	o.ProxyMemorySlopeMiBPerMin, _ = theilSen(lastTwoThirds(proxy, run))
	o.ExternalSlopeMiBPerMin, _ = theilSen(lastTwoThirds(external, run))
	o.MallocedSlopeMiBPerMin, _ = theilSen(lastTwoThirds(malloced, run))
	o.HeapUsedSlopeMiBPerMin, _ = theilSen(lastTwoThirds(heapUsed, run))
	if first != nil {
		o.LoopDelayP99Ms, o.LoopDelayWorstMs = loopDelayOf(first.LoopDelay, last.LoopDelay)
		// The bucket of the worst delay bounds it within three times. The
		// greatest delay since the start of the site is exact, but counts
		// the start too, before the first sample. The lesser of the two
		// still bounds the worst of the run, and is it whenever the worst
		// delay of the site came in the run.
		o.LoopDelayWorstMs = min(o.LoopDelayWorstMs, last.LoopDelayMaxSeconds*1000)
		// The bound of the bucket of the p99 may lie above the worst delay
		// itself, which also bounds the p99.
		o.LoopDelayP99Ms = min(o.LoopDelayP99Ms, o.LoopDelayWorstMs)
	}
	if pages != nil {
		o.Pages, o.TTFBMs = pages.Pages, pages.TTFBMs
		o.ServerErrorShare = pages.ServerErrs / pages.Pages
	}
	return &o, nil
}
