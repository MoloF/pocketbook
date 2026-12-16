package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// footprint -f bytes --noCategories writes the physical footprint of a
// process on a line of its own: the harness takes it, and refuses anything
// else as a footprint.
func TestParseFootprint(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		want    float64
		wantErr bool
	}{
		{name: "the output of macOS", output: "======================================================================\nbff [123]: 64-bit    Footprint: 22003712 B (16384 bytes per page)\n======================================================================\n\nAuxiliary data:\n    phys_footprint: 22003712 B\n    phys_footprint_peak: 23052288 B\n", want: 22003712},
		{name: "no footprint", output: "footprint: process 123 not found\n", wantErr: true},
		{name: "a footprint in another unit", output: "    phys_footprint: 21 MB\n", wantErr: true},
		{name: "a footprint of nothing", output: "    phys_footprint: 0 B\n", wantErr: true},
		{name: "a footprint that is no number", output: "    phys_footprint: many B\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFootprint([]byte(tt.output))
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Fatalf("parseFootprint = %v, %v; want %v, error %v", got, err, tt.want, tt.wantErr)
			}
		})
	}
}

// PR-100308: on macOS the memory of a process is judged by its footprint,
// which falls when the runtime gives pages back, and its RSS, which keeps
// counting them, is beside it without a budget; elsewhere the RSS is
// judged. A sample on macOS without a footprint is left out of the memory
// judged and counted. The heap in use is judged on both.
func TestTheMemoryJudgedIsTheFootprintOnMacOS(t *testing.T) {
	defer func(was bool) { footprintMeasured = was }(footprintMeasured)
	run := 5 * time.Minute
	track := func() *memoryTrack {
		var m memoryTrack
		for i := range 31 {
			at := time.Duration(i) * 10 * time.Second
			// The RSS climbs 2 MiB a minute, the footprint stands at 20 MiB,
			// the heap at 8 MiB; the first sample has no footprint yet.
			rss := (40 + 2*at.Minutes()) * bytesInMiB
			footprint := 20.0 * bytesInMiB
			if i == 0 {
				footprint = 0
			}
			m.add(at, memoryReading{rss: rss, footprint: footprint, heap: 8 * bytesInMiB})
		}
		return &m
	}

	footprintMeasured = true
	got, ok := track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 0) || got.MemoryPeakMiB != 20 || !near(got.RSSSlopeMiBPerMin, 2) || got.MissingFootprints != 1 || !near(got.HeapSlopeMiBPerMin, 0) || got.HeapPeakMiB != 8 {
		t.Fatalf("on macOS: %+v, %v; want the footprint judged, slope 0 and peak 20, the RSS slope 2 beside it and one sample without a footprint", got, ok)
	}

	footprintMeasured = false
	got, ok = track().result(run)
	if !ok || !near(got.MemorySlopeMiBPerMin, 2) || got.MemoryPeakMiB != 50 || got.MissingFootprints != 0 {
		t.Fatalf("elsewhere: %+v, %v; want the RSS judged, slope 2 and peak 50", got, ok)
	}

	footprintMeasured = true
	var none memoryTrack
	for i := range 31 {
		none.add(time.Duration(i)*10*time.Second, memoryReading{rss: 40 * bytesInMiB, heap: 8 * bytesInMiB})
	}
	if _, ok := none.result(run); ok {
		t.Fatal("on macOS a run without any footprint told a slope of the memory, want none")
	}
}

// The footprints are read for every process started, under the name of its
// program. A process started again is the new one; a read of the old one
// that ends after it is dropped, and a read that fails is counted.
func TestFootprintsFollowTheProcessesOfTheRun(t *testing.T) {
	f := newFootprints()
	f.watch("bff", 100)
	f.watch("player", 200)
	read := func(_ context.Context, pid int) (float64, error) {
		switch pid {
		case 100:
			f.watch("bff", 101) // restarted while it was read
			return 1 << 20, nil
		case 200:
			return 2 << 20, nil
		}
		return 0, errors.New("no such process")
	}
	f.readAll(context.Background(), read)
	if f.of("bff") != 0 || f.of("player") != 2<<20 {
		t.Fatalf("after one round: bff %v, player %v; want nothing of the old bff and the footprint of player", f.of("bff"), f.of("player"))
	}
	f.readAll(context.Background(), read)
	if f.failures != 1 || f.first == "" {
		t.Fatalf("a read of the new bff that failed: %d failures, %q; want one counted", f.failures, f.first)
	}
}

// Every process the harness starts has its footprint read, under the name
// of its program.
func TestChildIsWatchedForItsFootprint(t *testing.T) {
	started, err := startChild(t.TempDir()+"/sleep.log", time.Second, nil, "/bin/sleep", "5")
	if err != nil {
		t.Fatal(err)
	}
	defer started.halt()
	processFootprints.mu.Lock()
	pid := processFootprints.pids["sleep"]
	processFootprints.mu.Unlock()
	if pid != started.cmd.Process.Pid {
		t.Fatalf("the footprint of sleep is read for the process %d, want %d", pid, started.cmd.Process.Pid)
	}
}

// The site and the k6 of its pages start through nice: the process runs at
// siteNice from its start, and its footprint is still read under the name
// of its program, with the pid nice handed over to it.
func TestNiceChildRunsAtTheLowerPriority(t *testing.T) {
	started, err := startNiceChild(t.TempDir()+"/sleep.log", time.Second, nil, "/bin/sleep", "5")
	if err != nil {
		t.Fatal(err)
	}
	defer started.halt()
	processFootprints.mu.Lock()
	pid := processFootprints.pids["sleep"]
	processFootprints.mu.Unlock()
	if pid != started.cmd.Process.Pid {
		t.Fatalf("the footprint of sleep is read for the process %d, want %d", pid, started.cmd.Process.Pid)
	}
	// nice adds siteNice to the niceness of the harness, which a shell
	// may have raised already (zsh runs a job in the background at +5),
	// up to the greatest, 19.
	own, err := exec.CommandContext(t.Context(), "ps", "-o", "nice=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		t.Fatalf("ps: %v", err)
	}
	base, err := strconv.Atoi(strings.TrimSpace(string(own)))
	if err != nil {
		t.Fatalf("the niceness of the test: %v", err)
	}
	want := strconv.Itoa(min(base+siteNice, 19))
	// nice replaces itself with sleep: once the command of the pid is
	// sleep, its niceness is that of sleep.
	var command, niceness string
	for range 50 {
		out, err := exec.CommandContext(t.Context(), "ps", "-o", "comm=,nice=", "-p", strconv.Itoa(pid)).Output()
		if err != nil {
			t.Fatalf("ps: %v", err)
		}
		fields := strings.Fields(string(out))
		if len(fields) == 2 && filepath.Base(fields[0]) == "sleep" {
			command, niceness = fields[0], fields[1]
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if niceness != want {
		t.Errorf("the process %d runs %q at niceness %q, want sleep at %s, %d above the test", pid, command, niceness, want, siteNice)
	}
}
