package measure

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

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
	want := SiteScraped{
		RSSBytes: 104857600, HeapUsedBytes: 41943040, HeapAfterMajorGCBytes: 16777216, ExternalBytes: 2097152, ArrayBuffersBytes: 1048576, MallocedBytes: 524288,
		WatchdogStalls: 1, CatalogAgeSeconds: 0.8,
		LoopDelay: []HistogramBucket{{0.01, 90}, {0.05, 99}, {math.Inf(1), 100}}, LoopDelayMaxSeconds: 0.032,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseSiteMetrics = %+v, want %+v", got, want)
	}
	if _, err := parseSiteMetrics(strings.NewReader("# TYPE site_resident_memory_bytes gauge\nsite_resident_memory_bytes 1\n")); err == nil {
		t.Error("a /metrics without the heap of V8 was taken")
	}
}

// The worst delay of a run is the greatest delay of the site where the
// bucket of the run only bounds it, and the bucket where the greatest delay
// came at the start, before the run.
func TestSite_loopDelayWorst(t *testing.T) {
	run := 5 * time.Minute
	tests := []struct {
		name string
		// lastSlow is the count of the bucket up to 1 s at the end: one
		// delay past 50 ms in the run when it is one above the others.
		lastSlow float64
		// allSlow puts every delay of the run between 50 ms and 1 s.
		allSlow            bool
		greatest           float64
		wantP99, wantWorst float64
	}{
		{"a delay of 734 ms in the run", 2, false, 0.734, 50, 734},
		{"a slow start of 2 s, the run within 50 ms", 1, false, 2, 50, 50},
		{"every delay up to 1 s, the greatest 300 ms: the p99 is no more than the worst", 0, true, 0.3, 300, 300},
	}
	for _, tt := range tests {
		var samples []ChainSample
		for at := time.Duration(0); at <= run; at += 5 * time.Second {
			fast := 1 + at.Seconds()*50
			slow := fast
			if at == run {
				slow = fast - 1 + tt.lastSlow
			}
			if tt.allSlow {
				fast = 1
			}
			samples = append(samples, ChainSample{At: at, Site: &SiteScraped{
				RSSBytes: 100 * MiB, FootprintBytes: 100 * MiB, HeapUsedBytes: 30 * MiB,
				LoopDelay:           []HistogramBucket{{0.05, fast}, {1, slow}, {math.Inf(1), slow}},
				LoopDelayMaxSeconds: tt.greatest,
			}})
		}
		site, err := Site(samples, run, nil)
		if err != nil {
			t.Fatalf("%s: measureSite: %v", tt.name, err)
		}
		if site.LoopDelayP99Ms != tt.wantP99 || site.LoopDelayWorstMs != tt.wantWorst {
			t.Errorf("%s: p99 %v ms and worst %v ms, want %v and %v", tt.name, site.LoopDelayP99Ms, site.LoopDelayWorstMs, tt.wantP99, tt.wantWorst)
		}
	}
}
