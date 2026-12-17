package verdict

import (
	"maps"
	"math"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/measuretest"
)

// A leak of 2 MiB a minute in the site is judged by the slope of its memory
// over the last two thirds, and fails a budget of 1 MiB a minute.
func TestJudge_siteLeak(t *testing.T) {
	run := 5 * time.Minute
	var samples []measure.ChainSample
	for at := time.Duration(0); at <= run; at += 5 * time.Second {
		leaked := 2 * at.Minutes() * measure.MiB
		samples = append(samples, measure.ChainSample{At: at, Site: &measure.SiteScraped{
			RSSBytes: 100*measure.MiB + leaked, FootprintBytes: 100*measure.MiB + leaked, HeapUsedBytes: 30*measure.MiB + leaked, HeapAfterMajorGCBytes: 16*measure.MiB + leaked,
			LoopDelay: []measure.HistogramBucket{{UpperBound: 0.01, Count: at.Seconds() * 50}, {UpperBound: 0.05, Count: at.Seconds() * 50}, {UpperBound: math.Inf(1), Count: at.Seconds() * 50}}, ProxyMemoryBytes: 12 * measure.MiB,
		}})
	}
	site, err := measure.Site(samples, run, &measure.SitePages{Pages: 1000, ServerErrs: 1, TTFBMs: measure.Latency{P50: 5}})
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
	for _, c := range Judge(measuretest.SoakOfFiveMinutes().Budgets, measure.Outcome{Site: site}) {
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

// The heap slope of the site is judged on the live heap, read after the
// major GCs. The heap in use at a sample is a sawtooth of 18 to 47 MiB
// whose slope follows the phase the samples fall in (2.77 MiB/min in a CI
// run with a flat live heap): it is shown and not judged.
func TestJudge_siteLiveHeap(t *testing.T) {
	run := 5 * time.Minute
	// The sawtooth of a run of CI, samples 5 s apart: its troughs are flat
	// and its late samples fall high.
	sawtooth := []float64{15.8, 32.1, 34.5, 28.6, 25.8, 40.8, 30.5, 40.4, 21.6, 34.3, 38.9, 33.1, 20.1, 25.2, 39.7, 23.9,
		35.7, 31.0, 38.6, 45.6, 25.6, 31.5, 31.2, 22.1, 41.0, 33.2, 30.1, 38.0, 28.6, 23.8, 34.9, 29.2, 40.1, 21.1, 18.7,
		25.9, 36.5, 30.7, 40.3, 32.3, 23.4, 36.6, 33.8, 37.9, 21.0, 18.6, 25.7, 42.6, 29.9, 42.5, 43.6, 30.9, 47.1, 42.7,
		27.9, 43.3, 29.8, 37.8, 44.1, 25.9, 39.8}
	tests := []struct {
		name string
		// leak is the growth of the live heap, MiB a minute; majorEvery is
		// the time between two major GCs, 0 for a gauge that stopped.
		leak         float64
		majorEvery   time.Duration
		budgeted     bool
		wantReadings int
		// The checks of the run by name and whether they pass; a check
		// missing from the map must not be there.
		want map[string]bool
	}{
		{"a flat live heap under a sawtooth that rises", 0, 5 * time.Second, true, 41,
			map[string]bool{"site live heap readings": true, "site heap slope": true}},
		{"a live heap that grows by 1.2 MiB a minute", 1.2, 5 * time.Second, true, 41,
			map[string]bool{"site live heap readings": true, "site heap slope": false}},
		{"a gauge that stopped", 0, 0, true, 0,
			map[string]bool{"site live heap readings": false}},
		{"a major GC every 25 s, nine readings", 0, 25 * time.Second, true, 9,
			map[string]bool{"site live heap readings": false}},
		{"a gauge that stopped, and no heap budget", 0, 0, false, 0,
			map[string]bool{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			site, err := measure.Site(liveHeapSamples(sawtooth, tt.majorEvery, tt.leak), run, nil)
			if err != nil {
				t.Fatalf("measureSite: %v", err)
			}
			if site.HeapUsedSlopeMiBPerMin < 2 {
				t.Errorf("the sawtooth has a slope of %v MiB/min, want the 2.77 of CI", site.HeapUsedSlopeMiBPerMin)
			}
			if site.LiveHeapReadings != tt.wantReadings {
				t.Errorf("%d live heap readings in the last two thirds, want %d", site.LiveHeapReadings, tt.wantReadings)
			}
			b := measuretest.SoakOfFiveMinutes().Budgets
			if !tt.budgeted {
				b.SiteHeapSlopeMiBPerMin = nil
			}
			got := map[string]bool{}
			for _, c := range Judge(b, measure.Outcome{Site: site}) {
				if c.Name == "site live heap readings" || c.Name == "site heap slope" {
					got[c.Name] = c.Pass
				}
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("checks %v, want %v", got, tt.want)
			}
		})
	}
}

// liveHeapSamples are samples 5 s apart whose heap in use follows the
// sawtooth and whose live heap is read at every major GC: 16 MiB, a few KiB
// apart, and the leak. A majorEvery of zero is a gauge that stopped.
func liveHeapSamples(sawtooth []float64, majorEvery time.Duration, leak float64) []measure.ChainSample {
	var samples []measure.ChainSample
	for i, used := range sawtooth {
		at := time.Duration(i) * 5 * time.Second
		live := 16.0
		if majorEvery > 0 {
			gc := int(at / majorEvery)
			live = 16 + float64(gc%7)*0.01 + leak*(time.Duration(gc)*majorEvery).Minutes()
		}
		samples = append(samples, measure.ChainSample{At: at, Site: &measure.SiteScraped{
			RSSBytes: 200 * measure.MiB, FootprintBytes: 200 * measure.MiB,
			HeapUsedBytes: used * measure.MiB, HeapAfterMajorGCBytes: live * measure.MiB,
		}})
	}
	return samples
}
