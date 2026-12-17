package measure

import "time"

// MiB is the unit the report gives memory in.
const MiB = 1024 * 1024

// memoryReading is one reading of a process in a sample: its RSS, its
// footprint, zero where it is not measured or not read yet, and the heap in
// use of its Go runtime, go_memstats_heap_inuse_bytes.
type memoryReading struct {
	rss, footprint, heap float64
}

// judged is the memory of the reading that is judged, in MiB: its
// footprint on macOS, its RSS elsewhere. false when the footprint of the
// reading is missing on macOS.
func (m memoryReading) judged() (float64, bool) {
	if !FootprintMeasured {
		return m.rss / MiB, true
	}
	return m.footprint / MiB, m.footprint > 0
}

// MemoryOutcome is the memory of a process over a run: the memory judged,
// its RSS beside it, which has no budget on macOS, and the heap in use of
// its Go runtime. The slopes are over the last two thirds of the run, the
// peaks over all of it.
type MemoryOutcome struct {
	MemorySlopeMiBPerMin float64 `json:"memory_slope_mib_per_min"`
	MemoryPeakMiB        float64 `json:"memory_peak_mib"`
	RSSSlopeMiBPerMin    float64 `json:"rss_slope_mib_per_min"`
	RSSPeakMiB           float64 `json:"rss_peak_mib"`
	HeapSlopeMiBPerMin   float64 `json:"heap_slope_mib_per_min"`
	HeapPeakMiB          float64 `json:"heap_peak_mib"`
	// MissingFootprints counts the samples on macOS without a footprint:
	// they are left out of the slope and the peak of the memory.
	MissingFootprints int `json:"missing_footprints,omitempty"`
}

// memoryTrack gathers the memory of one process over the samples of a run.
type memoryTrack struct {
	memory, rss, heap []point
	outcome           MemoryOutcome
}

func (t *memoryTrack) add(at time.Duration, reading memoryReading) {
	if memory, ok := reading.judged(); ok {
		t.memory = append(t.memory, point{at: at, value: memory})
		t.outcome.MemoryPeakMiB = max(t.outcome.MemoryPeakMiB, memory)
	} else {
		t.outcome.MissingFootprints++
	}
	t.rss = append(t.rss, point{at: at, value: reading.rss / MiB})
	t.heap = append(t.heap, point{at: at, value: reading.heap / MiB})
	t.outcome.RSSPeakMiB = max(t.outcome.RSSPeakMiB, reading.rss/MiB)
	t.outcome.HeapPeakMiB = max(t.outcome.HeapPeakMiB, reading.heap/MiB)
}

// result is the memory of the process over a run of the length given;
// false when its last two thirds hold too few readings of the memory judged
// to tell a slope.
func (t *memoryTrack) result(run time.Duration) (MemoryOutcome, bool) {
	o := t.outcome
	var ok bool
	o.MemorySlopeMiBPerMin, ok = theilSen(lastTwoThirds(t.memory, run))
	o.RSSSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.rss, run))
	o.HeapSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.heap, run))
	return o, ok
}

// samplesWith counts the track's readings, for the error when no slope can
// be told.
func (t *memoryTrack) samplesWith() int {
	return len(t.memory)
}
