package obs

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The watchdog is tested on the clock of synctest: a test "waits" fifteen
// seconds without taking any, and a report that is due has been written by
// the time synctest.Wait returns.

const (
	testLoop    = "test-loop"
	testTimeout = 10 * time.Second
	testGrace   = 5 * time.Second
)

// lockedBuffer is a log the watchdog writes to from the goroutine of its
// timer while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

// watchedLoop is a watchdog with everything a test reads from it.
type watchedLoop struct {
	watchdog *Watchdog
	log      *lockedBuffer
	dumpDir  string
	registry *prometheus.Registry
}

func newWatchedLoop(t *testing.T) *watchedLoop {
	t.Helper()
	loop := &watchedLoop{
		log:      &lockedBuffer{},
		dumpDir:  t.TempDir(),
		registry: prometheus.NewRegistry(),
	}
	var err error
	loop.watchdog, err = NewWatchdog(newLogger(loop.log), WatchdogConfig{Grace: testGrace, DumpDir: loop.dumpDir})
	if err != nil {
		t.Fatal(err)
	}
	loop.registry.MustRegister(loop.watchdog.Collectors()...)
	return loop
}

// stalls returns watchdog_stalls_total of the loop, and whether the series
// exists at all.
func (l *watchedLoop) stalls(t *testing.T, loop string) (float64, bool) {
	t.Helper()
	families, err := l.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "watchdog_stalls_total" {
			continue
		}
		if metric := findMetric(family, map[string]string{"loop": loop}); metric != nil {
			return metric.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

// dumps returns the dump files written so far.
func (l *watchedLoop) dumps(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(l.dumpDir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// checkSilent fails the test if the watchdog has reported anything.
func (l *watchedLoop) checkSilent(t *testing.T) {
	t.Helper()
	if out := l.log.Bytes(); len(out) != 0 {
		t.Errorf("the watchdog wrote to the log, want nothing:\n%s", out)
	}
	if dumps := l.dumps(t); len(dumps) != 0 {
		t.Errorf("the watchdog wrote the dumps %v, want none", dumps)
	}
	if stalls, _ := l.stalls(t, testLoop); stalls != 0 {
		t.Errorf("watchdog_stalls_total = %v, want 0", stalls)
	}
}

func TestWatchdogStaysSilent(t *testing.T) {
	tests := []struct {
		name string
		// work is what the loop does between Begin and the end of the test.
		work func(watchdog *Watchdog)
	}{
		{
			name: "work that ends in its time",
			work: func(watchdog *Watchdog) {
				end := watchdog.Begin(testLoop, testTimeout)
				time.Sleep(testTimeout - time.Second)
				end()
			},
		},
		{
			name: "work cut off by its deadline that ends within the grace",
			work: func(watchdog *Watchdog) {
				end := watchdog.Begin(testLoop, testTimeout)
				time.Sleep(testTimeout + testGrace - time.Nanosecond)
				end()
			},
		},
		{
			// The loop waits for its next tick far longer than any work
			// may take: waiting is not work.
			name: "waiting between two pieces of work",
			work: func(watchdog *Watchdog) {
				for range 3 {
					end := watchdog.Begin(testLoop, testTimeout)
					time.Sleep(time.Second)
					end()
					time.Sleep(time.Hour)
				}
			},
		},
		{
			name: "no work at all",
			work: func(*Watchdog) {},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loop := newWatchedLoop(t)
			synctest.Test(t, func(t *testing.T) {
				tt.work(loop.watchdog)
				// Long after anything could still be due.
				time.Sleep(24 * time.Hour)
				synctest.Wait()
				loop.checkSilent(t)
			})
		})
	}
}

// Work that outlived its time and the grace gives one line of the level
// error with the name of the loop, a file with the stacks of the goroutines
// and +1 to watchdog_stalls_total.
func TestWatchdogReportsWorkThatOutlivedItsTime(t *testing.T) {
	loop := newWatchedLoop(t)
	synctest.Test(t, func(t *testing.T) {
		end := loop.watchdog.Begin(testLoop, testTimeout)

		// The series is there before anything went wrong.
		if stalls, found := loop.stalls(t, testLoop); !found || stalls != 0 {
			t.Errorf("after Begin: watchdog_stalls_total = %v, found = %t; want the series at 0", stalls, found)
		}

		time.Sleep(testTimeout + testGrace - time.Nanosecond)
		synctest.Wait()
		loop.checkSilent(t)

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		checkOneReport(t, loop)

		// The work goes on hanging, then ends: the stall was reported
		// once and is not reported again.
		time.Sleep(time.Hour)
		end()
		time.Sleep(time.Hour)
		synctest.Wait()
		checkOneReport(t, loop)
	})
}

// checkOneReport fails the test unless the watchdog has reported exactly
// one stall of the test loop.
func checkOneReport(t *testing.T, loop *watchedLoop) {
	t.Helper()

	line := decodeLogLine(t, loop.log.Bytes())
	checkLogField(t, line, "level", "ERROR")
	checkLogField(t, line, "loop", testLoop)
	checkLogField(t, line, "timeout", testTimeout.String())
	checkLogField(t, line, "grace", testGrace.String())

	dumps := loop.dumps(t)
	if len(dumps) != 1 {
		t.Fatalf("dump files = %v, want exactly one", dumps)
	}
	checkLogField(t, line, "goroutine_dump", dumps[0])
	if name := filepath.Base(dumps[0]); !strings.HasPrefix(name, "watchdog-"+testLoop+"-") {
		t.Errorf("the dump file is named %s, want the name of the loop in it", name)
	}
	dump, err := os.ReadFile(dumps[0])
	if err != nil {
		t.Fatal(err)
	}
	// The stack of the work that hangs is what the dump is for: here the
	// work is this test.
	for _, want := range []string{"goroutine ", "TestWatchdogReportsWorkThatOutlivedItsTime"} {
		if !bytes.Contains(dump, []byte(want)) {
			t.Errorf("the dump has no %q in it:\n%s", want, dump)
		}
	}

	if stalls, _ := loop.stalls(t, testLoop); stalls != 1 {
		t.Errorf("watchdog_stalls_total = %v, want 1", stalls)
	}
}

// A loop that stalls again and again must not fill the directory with
// dumps: every stall has its line and is counted, and the stalls that come
// within dumpInterval of a dump share its file. A stall after that gets a
// dump of its own.
func TestWatchdogWritesOneDumpForStallsCloseTogether(t *testing.T) {
	loop := newWatchedLoop(t)
	synctest.Test(t, func(t *testing.T) {
		// Two pieces of work that start a second apart, and both hang.
		endFirst := loop.watchdog.Begin(testLoop, testTimeout)
		defer endFirst()
		time.Sleep(time.Second)
		endSecond := loop.watchdog.Begin(testLoop, testTimeout)
		defer endSecond()
		time.Sleep(testTimeout + testGrace)
		synctest.Wait()

		dumps := loop.dumps(t)
		if len(dumps) != 1 {
			t.Fatalf("dump files after two stalls a second apart = %v, want exactly one", dumps)
		}
		lines := decodeLogLines(t, loop.log.Bytes())
		if len(lines) != 2 {
			t.Fatalf("the watchdog wrote %d lines for two stalls, want one for each", len(lines))
		}
		for _, line := range lines {
			checkLogField(t, line, "level", "ERROR")
			checkLogField(t, line, "loop", testLoop)
			checkLogField(t, line, "goroutine_dump", dumps[0])
		}
		if stalls, _ := loop.stalls(t, testLoop); stalls != 2 {
			t.Errorf("watchdog_stalls_total = %v, want 2: a stall without a dump of its own is counted all the same", stalls)
		}

		// The third piece of work stalls more than dumpInterval after the
		// dump.
		time.Sleep(dumpInterval)
		endThird := loop.watchdog.Begin(testLoop, testTimeout)
		defer endThird()
		time.Sleep(testTimeout + testGrace)
		synctest.Wait()

		later := loop.dumps(t)
		if len(later) != 2 {
			t.Fatalf("dump files after a stall %s later = %v, want a second one", dumpInterval, later)
		}
		lines = decodeLogLines(t, loop.log.Bytes())
		if len(lines) != 3 {
			t.Fatalf("the watchdog wrote %d lines for three stalls, want one for each", len(lines))
		}
		fresh := later[0]
		if fresh == dumps[0] {
			fresh = later[1]
		}
		checkLogField(t, lines[2], "goroutine_dump", fresh)
		if stalls, _ := loop.stalls(t, testLoop); stalls != 3 {
			t.Errorf("watchdog_stalls_total = %v, want 3", stalls)
		}
	})
}

// decodeLogLines decodes the JSON lines the watchdog wrote, in their order.
func decodeLogLines(t *testing.T, out []byte) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for raw := range bytes.Lines(out) {
		lines = append(lines, decodeLogLine(t, raw))
	}
	return lines
}

// Two loops watched by one watchdog are counted apart, and each piece of
// work is watched on its own: the workers of a consumer run many at once.
func TestWatchdogWatchesEveryPieceOfWorkOnItsOwn(t *testing.T) {
	loop := newWatchedLoop(t)
	synctest.Test(t, func(t *testing.T) {
		const otherLoop = "other-loop"

		endHung := loop.watchdog.Begin(testLoop, testTimeout)
		endSound := loop.watchdog.Begin(testLoop, testTimeout)
		endOther := loop.watchdog.Begin(otherLoop, time.Hour)

		time.Sleep(time.Second)
		endSound()
		time.Sleep(testTimeout + testGrace)
		synctest.Wait()

		if stalls, _ := loop.stalls(t, testLoop); stalls != 1 {
			t.Errorf("watchdog_stalls_total{loop=%q} = %v, want 1: one of the two pieces of work hangs", testLoop, stalls)
		}
		if stalls, found := loop.stalls(t, otherLoop); !found || stalls != 0 {
			t.Errorf("watchdog_stalls_total{loop=%q} = %v, found = %t; want 0: its work has an hour", otherLoop, stalls, found)
		}
		endHung()
		endOther()
	})
}

// Without a directory in its configuration the watchdog writes to the
// directory for temporary files, and a dump that cannot be written does not
// cost the line in the log.
func TestWatchdogDumpDirectory(t *testing.T) {
	tests := []struct {
		name string
		// tmpDir is what TMPDIR is set to: os.TempDir returns it.
		tmpDir   func(t *testing.T) string
		wantDump bool
	}{
		{name: "the temporary directory", tmpDir: func(t *testing.T) string { return t.TempDir() }, wantDump: true},
		{
			name:   "a directory that does not exist",
			tmpDir: func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := tt.tmpDir(t)
			t.Setenv("TMPDIR", tmpDir)

			log := &lockedBuffer{}
			watchdog, err := NewWatchdog(newLogger(log), DefaultWatchdogConfig())
			if err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				end := watchdog.Begin(testLoop, testTimeout)
				defer end()
				time.Sleep(testTimeout + DefaultWatchdogConfig().Grace)
				synctest.Wait()

				line := decodeLogLine(t, log.Bytes())
				checkLogField(t, line, "level", "ERROR")
				checkLogField(t, line, "loop", testLoop)

				dumps, err := filepath.Glob(filepath.Join(tmpDir, "watchdog-"+testLoop+"-*.txt"))
				if err != nil {
					t.Fatal(err)
				}
				if tt.wantDump {
					if len(dumps) != 1 {
						t.Fatalf("dump files in %s = %v, want exactly one", tmpDir, dumps)
					}
					checkLogField(t, line, "goroutine_dump", dumps[0])
					checkLogField(t, line, "goroutine_dump_error", "")
					return
				}
				checkLogField(t, line, "goroutine_dump", "")
				if _, found := line["goroutine_dump_error"]; !found {
					t.Errorf("the line does not say why there is no dump: %v", line)
				}
			})
		})
	}
}

func TestWatchdogConfig(t *testing.T) {
	if err := DefaultWatchdogConfig().Validate(); err != nil {
		t.Errorf("the default configuration is rejected: %v", err)
	}
	if got := DefaultWatchdogConfig().Grace; got != 5*time.Second {
		t.Errorf("default grace = %s, want 5s", got)
	}

	tests := []struct {
		name  string
		grace time.Duration
	}{
		{name: "no grace", grace: 0},
		{name: "negative grace", grace: -time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewWatchdog(newLogger(&lockedBuffer{}), WatchdogConfig{Grace: tt.grace}); err == nil {
				t.Error("NewWatchdog accepted the configuration, want an error")
			}
		})
	}
}
