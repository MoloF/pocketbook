package measure

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

// siteMetricsText is a whole /metrics of a site that is well, as
// web/site/server/metrics.ts writes it, less the series the harness does not
// read.
const siteMetricsText = `# TYPE site_resident_memory_bytes gauge
site_resident_memory_bytes 104857600
# TYPE site_heap_used_bytes gauge
site_heap_used_bytes 41943040
# TYPE site_heap_used_after_major_gc_bytes gauge
site_heap_used_after_major_gc_bytes 16777216
# TYPE site_heap_total_bytes gauge
site_heap_total_bytes 50331648
# TYPE site_heap_physical_bytes gauge
site_heap_physical_bytes 48234496
# TYPE site_heap_space_size_bytes gauge
site_heap_space_size_bytes{space="read_only_space"} 0
site_heap_space_size_bytes{space="new_space"} 16777216
site_heap_space_size_bytes{space="old_space"} 29360128
# TYPE site_external_memory_bytes gauge
site_external_memory_bytes 2097152
# TYPE site_array_buffers_bytes gauge
site_array_buffers_bytes 1048576
# TYPE site_malloced_memory_bytes gauge
site_malloced_memory_bytes 524288
# TYPE site_event_loop_delay_seconds histogram
site_event_loop_delay_seconds_bucket{le="0.01"} 90
site_event_loop_delay_seconds_bucket{le="0.05"} 99
site_event_loop_delay_seconds_bucket{le="+Inf"} 100
site_event_loop_delay_seconds_sum 1.5
site_event_loop_delay_seconds_count 100
# TYPE site_event_loop_delay_max_seconds gauge
site_event_loop_delay_max_seconds 0.032
# TYPE web_watchdog_stalls_total counter
web_watchdog_stalls_total 1
# TYPE site_catalog_age_seconds gauge
site_catalog_age_seconds 0.8
`

// Of the site the harness reads its memory, the heap of V8 with its spaces,
// the delay of its loop, the stalls and the age of its catalog, and refuses
// a /metrics without a series it follows.
func TestParseSiteMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    SiteScraped
		wantErr bool
	}{
		{
			name: "every series",
			text: siteMetricsText,
			want: SiteScraped{
				RSSBytes: 100 * MiB, HeapUsedBytes: 40 * MiB, HeapAfterMajorGCBytes: 16 * MiB,
				HeapTotalBytes: 48 * MiB, HeapPhysicalBytes: 46 * MiB,
				HeapSpaceBytes: map[string]float64{"read_only_space": 0, NewSpace: 16 * MiB, "old_space": 28 * MiB},
				ExternalBytes:  2 * MiB, ArrayBuffersBytes: 1 * MiB, MallocedBytes: 0.5 * MiB,
				WatchdogStalls: 1, CatalogAgeSeconds: 0.8,
				LoopDelay: []HistogramBucket{{0.01, 90}, {0.05, 99}, {math.Inf(1), 100}}, LoopDelayMaxSeconds: 0.032,
			},
		},
		{name: "only the resident memory", text: "# TYPE site_resident_memory_bytes gauge\nsite_resident_memory_bytes 1\n", wantErr: true},
		{name: "no heap allocated", text: withoutIn(siteMetricsText, "site_heap_total_bytes"), wantErr: true},
		{name: "no physical heap", text: withoutIn(siteMetricsText, "site_heap_physical_bytes"), wantErr: true},
		{name: "no spaces of the heap", text: withoutIn(siteMetricsText, "site_heap_space_size_bytes"), wantErr: true},
		{name: "no new space", text: withoutIn(siteMetricsText, `space="new_space"`), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseSiteMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseSiteMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseSiteMetrics = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The memory outside the heap of V8 is the memory judged less the pages of
// the heap the site touched. A step outside the heap leaves the heap V8
// allocated flat, and a step of the heap leaves the memory outside it flat:
// which of the two moved tells the allocator from V8.
func TestSite_outsideHeap(t *testing.T) {
	run := 5 * time.Minute
	tests := []struct {
		name string
		// footprint judges the footprint, as on macOS, and holds the RSS
		// flat; footprintGap takes it off every footprintGap-th sample.
		footprint    bool
		footprintGap int
		// heapStep and outsideStep are what the heap and the memory
		// outside it grow by halfway through the last two thirds.
		heapStep, outsideStep                                float64
		wantHeapTotalPeak, wantNewSpacePeak, wantOutsidePeak float64
	}{
		{name: "a step outside the heap", outsideStep: 16, wantHeapTotalPeak: 48, wantNewSpacePeak: 16, wantOutsidePeak: 76},
		{name: "a step of the heap", heapStep: 16, wantHeapTotalPeak: 64, wantNewSpacePeak: 32, wantOutsidePeak: 60},
		{name: "a step in the footprint", footprint: true, outsideStep: 16, wantHeapTotalPeak: 48, wantNewSpacePeak: 16, wantOutsidePeak: 76},
		{
			name: "a step in the footprint, some unread", footprint: true, footprintGap: 4, outsideStep: 16,
			wantHeapTotalPeak: 48, wantNewSpacePeak: 16, wantOutsidePeak: 76,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func(was bool) { FootprintMeasured = was }(FootprintMeasured)
			FootprintMeasured = tt.footprint
			samples := stepSamples(run, tt.footprint, tt.heapStep, tt.outsideStep)
			read := dropFootprints(samples, tt.footprintGap)
			site, err := Site(samples, run, nil)
			if err != nil {
				t.Fatalf("Site: %v", err)
			}
			// A sample without its footprint tells nothing of the memory
			// outside the heap: the run reads as if it never came.
			onlyRead, err := Site(read, run, nil)
			if err != nil {
				t.Fatalf("Site of the samples with a footprint: %v", err)
			}
			heap := site.V8HeapOutcome
			if heap.OutsideHeapPeakMiB != onlyRead.OutsideHeapPeakMiB || heap.OutsideHeapSlopeMiBPerMin != onlyRead.OutsideHeapSlopeMiBPerMin {
				t.Errorf("outside the heap: slope %v MiB/min, peak %v MiB, want %v and %v as without the samples with no footprint",
					heap.OutsideHeapSlopeMiBPerMin, heap.OutsideHeapPeakMiB, onlyRead.OutsideHeapSlopeMiBPerMin, onlyRead.OutsideHeapPeakMiB)
			}
			if heap.HeapTotalPeakMiB != tt.wantHeapTotalPeak || heap.NewSpacePeakMiB != tt.wantNewSpacePeak || heap.OutsideHeapPeakMiB != tt.wantOutsidePeak {
				t.Errorf("peaks of the heap, its new space and the memory outside it = %v, %v and %v MiB, want %v, %v and %v",
					heap.HeapTotalPeakMiB, heap.NewSpacePeakMiB, heap.OutsideHeapPeakMiB, tt.wantHeapTotalPeak, tt.wantNewSpacePeak, tt.wantOutsidePeak)
			}
			// A step is no line, so its slope is only told from 0.
			if slope := heap.HeapTotalSlopeMiBPerMin; slope < 0 || (slope > 0) != (tt.heapStep > 0) {
				t.Errorf("slope of the heap = %v MiB/min, want it above 0 only for a step of the heap", slope)
			}
			if slope := heap.OutsideHeapSlopeMiBPerMin; slope < 0 || (slope > 0) != (tt.outsideStep > 0) {
				t.Errorf("slope outside the heap = %v MiB/min, want it above 0 only for a step outside the heap", slope)
			}
		})
	}
}

// stepSamples is a run of the site whose heap V8 allocated is 48 MiB, 46 of
// them touched and 16 of them its new space, and whose memory outside the
// heap is 60 MiB, until the heap and the memory outside it step up by the
// MiB given at 200 s. The step of the heap is in its new space. With
// footprint the step outside is in the footprint and the RSS stays flat.
func stepSamples(run time.Duration, footprint bool, heapStep, outsideStep float64) []ChainSample {
	var samples []ChainSample
	for at := time.Duration(0); at <= run; at += 5 * time.Second {
		heap, outside := 0.0, 0.0
		if at >= 200*time.Second {
			heap, outside = heapStep, outsideStep
		}
		physical := 46 + heap
		judged := (60 + outside + physical) * MiB
		site := &SiteScraped{
			RSSBytes: judged, HeapAfterMajorGCBytes: 16 * MiB,
			HeapTotalBytes: (48 + heap) * MiB, HeapPhysicalBytes: physical * MiB,
			HeapSpaceBytes: map[string]float64{NewSpace: (16 + heap) * MiB, "old_space": 28 * MiB},
		}
		if footprint {
			site.RSSBytes, site.FootprintBytes = (60+physical)*MiB, judged
		}
		samples = append(samples, ChainSample{At: at, Site: site})
	}
	return samples
}

// dropFootprints takes the footprint off every gap-th sample, as a failed
// read of it does on macOS, and returns the samples that kept theirs. A gap
// of 0 takes none off.
func dropFootprints(samples []ChainSample, gap int) []ChainSample {
	var read []ChainSample
	for i, s := range samples {
		if gap > 0 && i%gap == 0 {
			s.Site.FootprintBytes = 0
			continue
		}
		read = append(read, s)
	}
	return read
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
