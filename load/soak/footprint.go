package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// footprintMeasured tells how the memory of a process is judged
// (PR-100308): on macOS by its physical footprint, phys_footprint, which the
// kernel lowers as soon as the Go runtime gives pages back with
// madvise(MADV_FREE_REUSABLE); its RSS, resident_size, keeps counting those
// pages until macOS needs the memory, and climbs over a run without a leak.
// On Linux, the runner of CI, the RSS drops with the pages and is judged.
var footprintMeasured = runtime.GOOS == "darwin"

// footprintEvery is how often the footprints of the processes are read. One
// read of footprint takes 0.1 to 0.3 s, and the processes of a run are
// seven: the reads run in a goroutine of their own, apart from the samples,
// which take the latest value.
const footprintEvery = 5 * time.Second

// footprints are the physical footprints of the processes of a run, by the
// name of their program: wallet, line, bff and so on. startChild gives every
// process it starts to processFootprints.
type footprints struct {
	mu    sync.Mutex
	pids  map[string]int
	bytes map[string]float64
	// failures counts the reads that failed, first the first of them.
	failures int
	first    string
}

func newFootprints() *footprints {
	return &footprints{pids: map[string]int{}, bytes: map[string]float64{}}
}

// processFootprints are the footprints of the processes the harness starts.
var processFootprints = newFootprints()

// watch reads the footprint of the process of the program from now on. A
// program started again is the new process; what was read of the old one
// is forgotten.
func (f *footprints) watch(program string, pid int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pids[program] = pid
	delete(f.bytes, program)
}

// of is the latest footprint of the process of the program in bytes; zero
// when none was read yet.
func (f *footprints) of(program string) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bytes[program]
}

// run reads every footprint every footprintEvery until ctx is done.
func (f *footprints) run(ctx context.Context, read func(context.Context, int) (float64, error)) {
	ticker := time.NewTicker(footprintEvery)
	defer ticker.Stop()
	for {
		f.readAll(ctx, read)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// readAll reads the footprint of every process once. A process that has
// exited is no failure: it is not read again until it is started anew.
func (f *footprints) readAll(ctx context.Context, read func(context.Context, int) (float64, error)) {
	f.mu.Lock()
	pids := make(map[string]int, len(f.pids))
	for program, pid := range f.pids {
		pids[program] = pid
	}
	f.mu.Unlock()
	for program, pid := range pids {
		value, err := read(ctx, pid)
		f.mu.Lock()
		switch {
		case ctx.Err() != nil:
		case err != nil && f.pids[program] == pid:
			f.failures++
			if f.first == "" {
				f.first = fmt.Sprintf("%s: %v", program, err)
			}
		case err == nil && f.pids[program] == pid:
			f.bytes[program] = value
		}
		f.mu.Unlock()
	}
}

// footprintTimeout bounds one read of footprint.
const footprintTimeout = 5 * time.Second

// readFootprint reads the physical footprint of the process in bytes with
// footprint(1) of macOS.
func readFootprint(ctx context.Context, pid int) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, footprintTimeout)
	defer cancel()
	output, err := exec.CommandContext(ctx, "footprint", "-f", "bytes", "--noCategories", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, fmt.Errorf("footprint of the process %d: %w", pid, err)
	}
	return parseFootprint(output)
}

// parseFootprint takes the line "phys_footprint: N B" out of the output of
// footprint -f bytes.
func parseFootprint(output []byte) (float64, error) {
	lines := bufio.NewScanner(bytes.NewReader(output))
	for lines.Scan() {
		rest, found := strings.CutPrefix(strings.TrimSpace(lines.Text()), "phys_footprint:")
		if !found {
			continue
		}
		number, unit, _ := strings.Cut(strings.TrimSpace(rest), " ")
		value, err := strconv.ParseFloat(number, 64)
		if err != nil || unit != "B" || value <= 0 {
			return 0, fmt.Errorf("footprint wrote phys_footprint %q, want a number of bytes", strings.TrimSpace(rest))
		}
		return value, nil
	}
	return 0, fmt.Errorf("footprint wrote no phys_footprint")
}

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
	if !footprintMeasured {
		return m.rss / bytesInMiB, true
	}
	return m.footprint / bytesInMiB, m.footprint > 0
}

// memoryOutcome is the memory of a process over a run: the memory judged,
// its RSS beside it, which has no budget on macOS, and the heap in use of
// its Go runtime. The slopes are over the last two thirds of the run, the
// peaks over all of it.
type memoryOutcome struct {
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
	outcome           memoryOutcome
}

func (t *memoryTrack) add(at time.Duration, reading memoryReading) {
	if memory, ok := reading.judged(); ok {
		t.memory = append(t.memory, point{at: at, value: memory})
		t.outcome.MemoryPeakMiB = max(t.outcome.MemoryPeakMiB, memory)
	} else {
		t.outcome.MissingFootprints++
	}
	t.rss = append(t.rss, point{at: at, value: reading.rss / bytesInMiB})
	t.heap = append(t.heap, point{at: at, value: reading.heap / bytesInMiB})
	t.outcome.RSSPeakMiB = max(t.outcome.RSSPeakMiB, reading.rss/bytesInMiB)
	t.outcome.HeapPeakMiB = max(t.outcome.HeapPeakMiB, reading.heap/bytesInMiB)
}

// result is the memory of the process over a run of the length given;
// false when its last two thirds hold too few readings of the memory judged
// to tell a slope.
func (t *memoryTrack) result(run time.Duration) (memoryOutcome, bool) {
	o := t.outcome
	var ok bool
	o.MemorySlopeMiBPerMin, ok = theilSen(lastTwoThirds(t.memory, run))
	o.RSSSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.rss, run))
	o.HeapSlopeMiBPerMin, _ = theilSen(lastTwoThirds(t.heap, run))
	return o, ok
}

// samplesWith is the count of readings of the track, for the error of a
// slope that cannot be told.
func (t *memoryTrack) samplesWith() int {
	return len(t.memory)
}
