package measure

import (
	"time"

	dto "github.com/prometheus/client_model/go"
)

// MiB is the unit the report gives memory in.
const MiB = 1024 * 1024

// runtimeReserve reads from /metrics the memory a Go runtime holds beyond
// its live data: the free heap it has not given back to the OS,
// go_memstats_heap_idle_bytes less go_memstats_heap_released_bytes, and the
// stacks of its goroutines, go_memstats_stack_inuse_bytes. Each of the three
// must be there, as every gauge a budget rests on.
func runtimeReserve(families map[string]*dto.MetricFamily) (float64, error) {
	idle, err := gauge(families, "go_memstats_heap_idle_bytes")
	if err != nil {
		return 0, err
	}
	released, err := gauge(families, "go_memstats_heap_released_bytes")
	if err != nil {
		return 0, err
	}
	stacks, err := gauge(families, "go_memstats_stack_inuse_bytes")
	if err != nil {
		return 0, err
	}
	return idle - released + stacks, nil
}

// memoryReading is one reading of a process in a sample: its RSS, its
// footprint, zero where it is not measured or not read yet, the heap in
// use of its Go runtime, go_memstats_heap_inuse_bytes, and the reserve of
// that runtime (runtimeReserve), zero for the site.
type memoryReading struct {
	rss, footprint, heap, reserve float64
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
//
// The slope of the memory of a Go process is taken of that memory less the
// reserve of its runtime. When the load arrives, the runtime grows the
// stacks of its goroutines and keeps the heap it freed for the next
// allocations: a step of a few MiB that then stands, which a slope over a
// few minutes reads as growth. A leak of the heap or of native memory
// lifts what is left all the same; a leak of goroutines is found by their
// own slope.
type MemoryOutcome struct {
	MemorySlopeMiBPerMin float64 `json:"memory_slope_mib_per_min"`
	// RawMemorySlopeMiBPerMin is the slope of the memory itself, the
	// reserve not taken off, which no budget judges; nil for the site,
	// which is not Go and is judged on its memory itself.
	RawMemorySlopeMiBPerMin *float64 `json:"raw_memory_slope_mib_per_min,omitempty"`
	MemoryPeakMiB           float64  `json:"memory_peak_mib"`
	RSSSlopeMiBPerMin       float64  `json:"rss_slope_mib_per_min"`
	RSSPeakMiB              float64  `json:"rss_peak_mib"`
	HeapSlopeMiBPerMin      float64  `json:"heap_slope_mib_per_min"`
	HeapPeakMiB             float64  `json:"heap_peak_mib"`
	// MissingFootprints counts the samples on macOS without a footprint:
	// they are left out of the slope and the peak of the memory.
	MissingFootprints int `json:"missing_footprints,omitempty"`
}

// memoryTrack gathers the memory of one process over the samples of a run.
type memoryTrack struct {
	// goRuntime marks the track of a Go process: its memory is judged less
	// the reserve of its runtime, and the slope of the memory itself is
	// kept beside it.
	goRuntime bool
	// memory is the memory judged, less the reserve on the track of a Go
	// process; raw is the memory itself, kept on that track alone.
	memory, raw, rss, heap []point
	outcome                MemoryOutcome
}

func (t *memoryTrack) add(at time.Duration, reading memoryReading) {
	if memory, ok := reading.judged(); ok {
		t.addJudged(at, memory, reading.reserve)
	} else {
		t.outcome.MissingFootprints++
	}
	t.rss = append(t.rss, point{at: at, value: reading.rss / MiB})
	t.heap = append(t.heap, point{at: at, value: reading.heap / MiB})
	t.outcome.RSSPeakMiB = max(t.outcome.RSSPeakMiB, reading.rss/MiB)
	t.outcome.HeapPeakMiB = max(t.outcome.HeapPeakMiB, reading.heap/MiB)
}

// addJudged adds a reading of the memory judged, in MiB, and the reserve of
// the runtime in bytes. The track of a Go process takes the reserve off and
// keeps the memory itself beside it; any other track takes the memory as it
// is.
func (t *memoryTrack) addJudged(at time.Duration, memory, reserve float64) {
	t.outcome.MemoryPeakMiB = max(t.outcome.MemoryPeakMiB, memory)
	if !t.goRuntime {
		t.memory = append(t.memory, point{at: at, value: memory})
		return
	}
	t.memory = append(t.memory, point{at: at, value: memory - reserve/MiB})
	t.raw = append(t.raw, point{at: at, value: memory})
}

// result is the memory of the process over a run of the length given;
// false when its last two thirds hold too few readings of the memory judged
// to tell a slope.
func (t *memoryTrack) result(run time.Duration) (MemoryOutcome, bool) {
	o := t.outcome
	var ok bool
	o.MemorySlopeMiBPerMin, ok = theilSen(lastTwoThirds(t.memory, run))
	if t.goRuntime {
		raw, _ := theilSen(lastTwoThirds(t.raw, run))
		o.RawMemorySlopeMiBPerMin = &raw
	}
	o.RSSSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.rss, run))
	o.HeapSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.heap, run))
	return o, ok
}

// samplesWith counts the track's readings, for the error when no slope can
// be told.
func (t *memoryTrack) samplesWith() int {
	return len(t.memory)
}
