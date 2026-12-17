package measure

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

// FootprintMeasured tells how the memory of a process is judged: on macOS by
// its physical footprint, phys_footprint, which the kernel lowers as soon as
// the Go runtime gives pages back with madvise(MADV_FREE_REUSABLE); its RSS,
// resident_size, keeps counting those pages until macOS needs the memory, and
// climbs over a run without a leak. On Linux, the runner of CI, the RSS drops
// with the pages and is judged.
var FootprintMeasured = runtime.GOOS == "darwin"

// footprintEvery is how often the footprints of the processes are read. One
// read of footprint takes 0.1 to 0.3 s, and the processes of a run are
// seven: the reads run in a goroutine of their own, apart from the samples,
// which take the latest value.
const footprintEvery = 5 * time.Second

// footprintTimeout bounds one read of footprint.
const footprintTimeout = 5 * time.Second

// Footprints are a run's processes' physical footprints, by program name:
// wallet, line, bff and so on. chain.StartChild gives every process it
// starts to ProcessFootprints.
type Footprints struct {
	mu    sync.Mutex
	pids  map[string]int
	bytes map[string]float64
	// failures counts the reads that failed, first the first of them.
	failures int
	first    string
}

func newFootprints() *Footprints {
	return &Footprints{pids: map[string]int{}, bytes: map[string]float64{}}
}

// ProcessFootprints are the footprints of the processes the harness starts.
var ProcessFootprints = newFootprints()

// Watch reads the footprint of the process of the program from now on. A
// program started again is the new process; what was read of the old one
// is forgotten.
func (f *Footprints) Watch(program string, pid int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pids[program] = pid
	delete(f.bytes, program)
}

// PID is the process watched under program's name; zero when none is.
func (f *Footprints) PID(program string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pids[program]
}

// Of is the latest footprint of the process of the program in bytes; zero
// when none was read yet.
func (f *Footprints) Of(program string) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bytes[program]
}

// Run reads every footprint every footprintEvery until ctx is done.
func (f *Footprints) Run(ctx context.Context, read func(context.Context, int) (float64, error)) {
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
func (f *Footprints) readAll(ctx context.Context, read func(context.Context, int) (float64, error)) {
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

// ReadFootprint reads the physical footprint of the process in bytes with
// footprint(1) of macOS.
func ReadFootprint(ctx context.Context, pid int) (float64, error) {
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
