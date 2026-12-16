package main

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

// healthySite is what five minutes of pages of both brands come to when
// the site and web-proxy keep up with them.
func healthySite() *siteOutcome {
	return &siteOutcome{
		memoryOutcome:             memoryOutcome{MemorySlopeMiBPerMin: 0.1, MemoryPeakMiB: 120, HeapSlopeMiBPerMin: 0.05, HeapPeakMiB: 40},
		TTFBMs:                    latency{P50: 8, P95: 20, P99: 40, Worst: 90},
		Pages:                     15000,
		LoopDelayP99Ms:            15,
		LoopDelayWorstMs:          60,
		CatalogAgeWorstS:          1.5,
		ProxyMemorySlopeMiBPerMin: 0.01,
		ProxyMemoryPeakMiB:        12,
	}
}

func TestParseSiteMetrics(t *testing.T) {
	text := strings.Join([]string{
		"# TYPE site_resident_memory_bytes gauge", "site_resident_memory_bytes 104857600",
		"# TYPE site_heap_used_bytes gauge", "site_heap_used_bytes 41943040",
		"# TYPE site_heap_used_after_major_gc_bytes gauge", "site_heap_used_after_major_gc_bytes 16777216",
		"# TYPE site_external_memory_bytes gauge", "site_external_memory_bytes 2097152",
		"# TYPE site_array_buffers_bytes gauge", "site_array_buffers_bytes 1048576",
		"# TYPE site_malloced_memory_bytes gauge", "site_malloced_memory_bytes 524288",
		"# TYPE site_event_loop_delay_seconds histogram",
		`site_event_loop_delay_seconds_bucket{le="0.01"} 90`,
		`site_event_loop_delay_seconds_bucket{le="0.05"} 99`,
		`site_event_loop_delay_seconds_bucket{le="+Inf"} 100`,
		"site_event_loop_delay_seconds_sum 1.5",
		"site_event_loop_delay_seconds_count 100",
		"# TYPE site_event_loop_delay_max_seconds gauge", "site_event_loop_delay_max_seconds 0.032",
		"# TYPE web_watchdog_stalls_total counter", "web_watchdog_stalls_total 1",
		"# TYPE site_catalog_age_seconds gauge", "site_catalog_age_seconds 0.8",
		"",
	}, "\n")
	got, err := parseSiteMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatalf("parseSiteMetrics: %v", err)
	}
	want := siteScraped{
		RSSBytes: 104857600, HeapUsedBytes: 41943040, HeapAfterMajorGCBytes: 16777216, ExternalBytes: 2097152, ArrayBuffersBytes: 1048576, MallocedBytes: 524288,
		WatchdogStalls: 1, CatalogAgeSeconds: 0.8,
		LoopDelay: []loopBucket{{0.01, 90}, {0.05, 99}, {math.Inf(1), 100}}, LoopDelayMaxSeconds: 0.032,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseSiteMetrics = %+v, want %+v", got, want)
	}
	if _, err := parseSiteMetrics(strings.NewReader("# TYPE site_resident_memory_bytes gauge\nsite_resident_memory_bytes 1\n")); err == nil {
		t.Error("a /metrics without the heap of V8 was taken")
	}
}

func TestParseMemUsage(t *testing.T) {
	tests := []struct {
		text string
		want float64
	}{
		{"12.5MiB / 7.75GiB\n", 12.5 * (1 << 20)},
		{"900KiB / 1GiB", 900 * (1 << 10)},
		{"1.2GB / 8GB", 1.2e9},
	}
	for _, tt := range tests {
		got, err := parseMemUsage(tt.text)
		if err != nil || got != tt.want {
			t.Errorf("parseMemUsage(%q) = %v, %v, want %v", tt.text, got, err, tt.want)
		}
	}
	if _, err := parseMemUsage("--"); err == nil {
		t.Error("docker stats without a memory was taken")
	}
}

// AC-100013: a leak of 2 MiB a minute in the site is judged by the slope of
// its memory over the last two thirds, and fails a budget of 1 MiB a minute.
func TestMeasureSiteJudgesALeak(t *testing.T) {
	run := 5 * time.Minute
	var samples []chainSample
	for at := time.Duration(0); at <= run; at += 5 * time.Second {
		leaked := 2 * at.Minutes() * bytesInMiB
		samples = append(samples, chainSample{At: at, Site: &siteScraped{
			RSSBytes: 100*bytesInMiB + leaked, FootprintBytes: 100*bytesInMiB + leaked, HeapUsedBytes: 30*bytesInMiB + leaked, HeapAfterMajorGCBytes: 16*bytesInMiB + leaked,
			LoopDelay: []loopBucket{{0.01, at.Seconds() * 50}, {0.05, at.Seconds() * 50}, {math.Inf(1), at.Seconds() * 50}}, ProxyMemoryBytes: 12 * bytesInMiB,
		}})
	}
	site, err := measureSite(samples, run, &sitePages{Pages: 1000, ServerErrs: 1, TTFBMs: latency{P50: 5}})
	if err != nil {
		t.Fatalf("measureSite: %v", err)
	}
	if site.MemorySlopeMiBPerMin < 1.9 || site.HeapSlopeMiBPerMin < 1.9 {
		t.Errorf("slopes = %v and %v MiB/min, want 2", site.MemorySlopeMiBPerMin, site.HeapSlopeMiBPerMin)
	}
	if site.ServerErrorShare != 0.001 || site.ProxyMemorySlopeMiBPerMin != 0 {
		t.Errorf("5xx share = %v, proxy slope = %v", site.ServerErrorShare, site.ProxyMemorySlopeMiBPerMin)
	}
	failed := map[string]bool{}
	for _, c := range judge(soakOfFiveMinutes().Budgets, outcome{Site: site}) {
		if !c.Pass {
			failed[c.Name] = true
		}
	}
	for _, name := range []string{"site memory slope", "site heap slope", "site 5xx share"} {
		if !failed[name] {
			t.Errorf("%s passed a leak of 2 MiB/min and a 5xx", name)
		}
	}
	if failed["site TTFB p50"] || failed["web-proxy memory slope"] {
		t.Errorf("checks failed that hold: %v", failed)
	}
}

func TestTheProfilesOfTheSite(t *testing.T) {
	e2e, err := loadProfile("../healthz.budgets.json", "e2e")
	if err != nil {
		t.Fatalf("loadProfile e2e: %v", err)
	}
	if !e2e.EndToEnd || e2e.SiteRate != 0 || time.Duration(e2e.EventLifetime) != time.Minute {
		t.Errorf("e2e = %+v, want the end-to-end tests, no k6 of pages and matches of a minute", e2e)
	}
	for _, refused := range []struct{ json, want string }{
		{`{"x": {"rate": 1, "site_rate": 5, "duration": "30s", "budgets": {"errors": 0}}}`, "the site runs with BFF"},
		{`{"x": {` + smokeRates + `, "duration": "30s", "budgets": {"site_ttfb_p50_ms": 50}}}`, "site_rate is not"},
		{`{"x": {"rate": 1, "duration": "30s", "budgets": {"errors": 0, "site_watchdog_stalls": 0}}}`, "the site runs with the bets"},
	} {
		if _, err := loadProfile(writeBudgets(t, refused.json), "x"); err == nil || !strings.Contains(err.Error(), refused.want) {
			t.Errorf("%s: error %v, want %q", refused.json, err, refused.want)
		}
	}
}

// The p99 and the worst of the delay of the loop come from the buckets the
// run added between its first and its last sample: what the site did
// before the run does not count, and a scrape by Prometheus takes nothing.
func TestLoopDelayOf(t *testing.T) {
	bounds := []float64{0.01, 0.05, 1, 30, math.Inf(1)}
	histogram := func(counts ...float64) []loopBucket {
		buckets := make([]loopBucket, len(bounds))
		for i := range bounds {
			buckets[i] = loopBucket{bounds[i], counts[i]}
		}
		return buckets
	}
	// Before the run: a slow start of 5 delays past a second.
	before := histogram(10, 10, 10, 15, 15)
	tests := []struct {
		name         string
		last         []loopBucket
		p99, worstMs float64
	}{
		{"all within 10 ms", histogram(1010, 1010, 1010, 1015, 1015), 10, 10},
		{"one in a hundred up to 50 ms", histogram(1000, 1010, 1010, 1015, 1015), 10, 50},
		{"two in a hundred up to 50 ms", histogram(990, 1010, 1010, 1015, 1015), 50, 50},
		{"a stall of 6 s", histogram(1009, 1009, 1009, 1015, 1015), 10, 30000},
		{"a stall past 30 s", histogram(1009, 1009, 1009, 1014, 1015), 10, loopBeyondMs},
		{"no delay measured", before, 0, 0},
	}
	for _, tt := range tests {
		p99, worst := loopDelayOf(before, tt.last)
		if p99 != tt.p99 || worst != tt.worstMs {
			t.Errorf("%s: p99 %v, worst %v; want %v and %v", tt.name, p99, worst, tt.p99, tt.worstMs)
		}
	}
}

// The worst delay of a run is the greatest delay of the site where the
// bucket of the run only bounds it, and the bucket where the greatest delay
// came at the start, before the run.
func TestMeasureSiteTakesTheWorstDelayOfTheLoop(t *testing.T) {
	run := 5 * time.Minute
	tests := []struct {
		name string
		// lastSlow is the count of the bucket up to 1 s at the end: one
		// delay past 50 ms in the run when it is one above the others.
		lastSlow  float64
		greatest  float64
		wantWorst float64
	}{
		{"a delay of 734 ms in the run", 2, 0.734, 734},
		{"a slow start of 2 s, the run within 50 ms", 1, 2, 50},
	}
	for _, tt := range tests {
		var samples []chainSample
		for at := time.Duration(0); at <= run; at += 5 * time.Second {
			fast := 1 + at.Seconds()*50
			slow := fast
			if at == run {
				slow = fast - 1 + tt.lastSlow
			}
			samples = append(samples, chainSample{At: at, Site: &siteScraped{
				RSSBytes: 100 * bytesInMiB, FootprintBytes: 100 * bytesInMiB, HeapUsedBytes: 30 * bytesInMiB,
				LoopDelay:           []loopBucket{{0.05, fast}, {1, slow}, {math.Inf(1), slow}},
				LoopDelayMaxSeconds: tt.greatest,
			}})
		}
		site, err := measureSite(samples, run, nil)
		if err != nil {
			t.Fatalf("%s: measureSite: %v", tt.name, err)
		}
		if site.LoopDelayWorstMs != tt.wantWorst {
			t.Errorf("%s: worst %v ms, want %v", tt.name, site.LoopDelayWorstMs, tt.wantWorst)
		}
	}
}

// The heap slope of the site is judged on the live heap, read after the
// major GCs. The heap in use at a sample is a sawtooth of 18 to 47 MiB
// whose slope follows the phase the samples fall in (2.77 MiB/min in a CI
// run with a flat live heap): it is shown and not judged.
func TestMeasureSiteJudgesTheLiveHeap(t *testing.T) {
	run := 5 * time.Minute
	// The sawtooth of a run of CI, samples 5 s apart: its troughs are flat
	// and its late samples fall high.
	sawtooth := []float64{15.8, 32.1, 34.5, 28.6, 25.8, 40.8, 30.5, 40.4, 21.6, 34.3, 38.9, 33.1, 20.1, 25.2, 39.7, 23.9,
		35.7, 31.0, 38.6, 45.6, 25.6, 31.5, 31.2, 22.1, 41.0, 33.2, 30.1, 38.0, 28.6, 23.8, 34.9, 29.2, 40.1, 21.1, 18.7,
		25.9, 36.5, 30.7, 40.3, 32.3, 23.4, 36.6, 33.8, 37.9, 21.0, 18.6, 25.7, 42.6, 29.9, 42.5, 43.6, 30.9, 47.1, 42.7,
		27.9, 43.3, 29.8, 37.8, 44.1, 25.9, 39.8}
	tests := []struct {
		name string
		// leak is the growth of the live heap, MiB a minute.
		leak     float64
		wantPass bool
	}{
		{"a flat live heap under a sawtooth that rises", 0, true},
		{"a live heap that grows by 1.2 MiB a minute", 1.2, false},
	}
	for _, tt := range tests {
		var samples []chainSample
		for i, used := range sawtooth {
			at := time.Duration(i) * 5 * time.Second
			// A new major GC every 5 s: its reading of 16 MiB, a few KiB
			// apart, and the leak.
			live := 16 + float64(i%7)*0.01 + tt.leak*at.Minutes()
			samples = append(samples, chainSample{At: at, Site: &siteScraped{
				RSSBytes: 200 * bytesInMiB, FootprintBytes: 200 * bytesInMiB,
				HeapUsedBytes: used * bytesInMiB, HeapAfterMajorGCBytes: live * bytesInMiB,
			}})
		}
		site, err := measureSite(samples, run, nil)
		if err != nil {
			t.Fatalf("%s: measureSite: %v", tt.name, err)
		}
		if site.HeapUsedSlopeMiBPerMin < 2 {
			t.Errorf("%s: the sawtooth has a slope of %v MiB/min, want the 2.77 of CI", tt.name, site.HeapUsedSlopeMiBPerMin)
		}
		if site.LiveHeapReadings != 41 {
			t.Errorf("%s: %d readings of the live heap in the last two thirds, want 41", tt.name, site.LiveHeapReadings)
		}
		passed := true
		for _, c := range judge(soakOfFiveMinutes().Budgets, outcome{Site: site}) {
			if c.Name == "site heap slope" {
				passed = c.Pass
			}
		}
		if passed != tt.wantPass {
			t.Errorf("%s: site heap slope %v MiB/min passed %v, want %v", tt.name, site.HeapSlopeMiBPerMin, passed, tt.wantPass)
		}
	}
}
