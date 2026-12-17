package measure

import (
	"testing"
	"time"
)

// On macOS the memory of a process is judged by its footprint, which falls
// when the runtime gives pages back, and its RSS, which keeps counting them,
// is beside it without a budget; elsewhere the RSS is judged. A sample on
// macOS without a footprint is left out of the memory judged and counted.
// The heap in use is judged on both.
func TestMemoryTrack_footprint(t *testing.T) {
	defer func(was bool) { FootprintMeasured = was }(FootprintMeasured)
	run := 5 * time.Minute
	track := func() *memoryTrack {
		var m memoryTrack
		for i := range 31 {
			at := time.Duration(i) * 10 * time.Second
			// The RSS climbs 2 MiB a minute, the footprint stands at 20 MiB,
			// the heap at 8 MiB; the first sample has no footprint yet.
			rss := (40 + 2*at.Minutes()) * MiB
			footprint := 20.0 * MiB
			if i == 0 {
				footprint = 0
			}
			m.add(at, memoryReading{rss: rss, footprint: footprint, heap: 8 * MiB})
		}
		return &m
	}

	FootprintMeasured = true
	got, ok := track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 0) || got.MemoryPeakMiB != 20 || !near(got.RSSSlopeMiBPerMin, 2) || got.MissingFootprints != 1 || !near(got.HeapSlopeMiBPerMin, 0) || got.HeapPeakMiB != 8 {
		t.Fatalf("on macOS: %+v, %v; want the footprint judged, slope 0 and peak 20, the RSS slope 2 beside it and one sample without a footprint", got, ok)
	}

	FootprintMeasured = false
	got, ok = track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 2) || got.MemoryPeakMiB != 50 || got.MissingFootprints != 0 {
		t.Fatalf("elsewhere: %+v, %v; want the RSS judged, slope 2 and peak 50", got, ok)
	}

	FootprintMeasured = true
	var none memoryTrack
	for i := range 31 {
		none.add(time.Duration(i)*10*time.Second, memoryReading{rss: 40 * MiB, heap: 8 * MiB})
	}
	if _, ok := none.result(run); ok {
		t.Fatal("on macOS a run without any footprint told a slope of the memory, want none")
	}
}
