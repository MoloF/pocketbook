package obs

import (
	"errors"
	"log/slog"
	"os"
	"runtime/pprof"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// WatchdogConfig is the configuration of a Watchdog.
type WatchdogConfig struct {
	// Grace is how long a piece of work may outlive its own time before
	// the watchdog reports it.
	Grace time.Duration
	// DumpDir is the directory the goroutine dumps are written to. Empty:
	// the directory for temporary files of the system.
	DumpDir string
}

// DefaultWatchdogConfig returns the configuration a service starts with.
func DefaultWatchdogConfig() WatchdogConfig {
	return WatchdogConfig{Grace: 5 * time.Second}
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c WatchdogConfig) Validate() error {
	// With no grace, work that ends exactly on its deadline, as work cut
	// off by that deadline does, would be reported every time.
	if c.Grace <= 0 {
		return errors.New("watchdog grace: must be positive")
	}
	return nil
}

// Watchdog reports the work of a long-lived loop that hangs: one iteration
// of a relay, one attempt of a message handler, one pass of a background
// check.
//
// Every such piece of work has a time of its own to finish in, and is cut
// off by its context when the time runs out. The watchdog is for what that
// did not stop: work still running Grace after its time has passed. It then
// writes one line of the level error, saves the stacks of all goroutines to
// a file and counts the stall in watchdog_stalls_total.
//
// It watches work, not waiting: a loop that sleeps until its next tick or
// waits for a message is between two pieces of work, and nothing is watched
// then.
//
// Every stall gets its line and is counted, but the stacks are saved at
// most once in dumpInterval: a stall that falls within that time of the last
// dump names the file of that dump in its line.
type Watchdog struct {
	logger  *slog.Logger
	grace   time.Duration
	dumpDir string
	stalls  *prometheus.CounterVec

	// mu guards the two fields below: the stalls are reported from the
	// goroutines of their timers.
	mu sync.Mutex
	// lastDump is the file of the last dump that was written and lastDumpAt
	// the moment it was; the zero time until the first one.
	lastDump   string
	lastDumpAt time.Time
}

// dumpInterval is the shortest time between two goroutine dumps. A loop
// whose every piece of work outlives its time stalls again and again, and a
// file with the stacks of the whole process for each stall would fill the
// directory. One dump shows what hangs; the next one is worth having when
// things have had time to change.
const dumpInterval = time.Minute

// NewWatchdog returns a watchdog that reports to logger.
func NewWatchdog(logger *slog.Logger, cfg WatchdogConfig) (*Watchdog, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Watchdog{
		logger:  logger,
		grace:   cfg.Grace,
		dumpDir: cfg.DumpDir,
		stalls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "watchdog_stalls_total",
			Help: "Pieces of work of a long-lived loop that were still running after their own time and the grace of the watchdog, by loop.",
		}, []string{"loop"}),
	}, nil
}

// Collectors returns the metrics of the watchdog, for Telemetry.Register.
func (w *Watchdog) Collectors() []prometheus.Collector {
	return []prometheus.Collector{w.stalls}
}

// Begin marks the start of one piece of work of the loop named loop, which
// has timeout to finish in. The function it returns marks the end of the
// work and must be called, whether the work succeeded or not.
//
// loop is a short name fixed in the code, such as "outbox-relay": it labels
// the metric and is a part of the name of the dump file.
//
// Work that has not ended after timeout and the grace is reported once,
// however long it then goes on.
func (w *Watchdog) Begin(loop string, timeout time.Duration) (end func()) {
	// The series exists from the first piece of work on: zero stalls is
	// then a value on /metrics and not an absent metric.
	stalls := w.stalls.WithLabelValues(loop)

	timer := time.AfterFunc(timeout+w.grace, func() {
		w.report(loop, timeout, stalls)
	})
	return func() { timer.Stop() }
}

func (w *Watchdog) report(loop string, timeout time.Duration, stalls prometheus.Counter) {
	stalls.Inc()

	fields := []any{
		"loop", loop,
		"timeout", timeout.String(),
		"grace", w.grace.String(),
	}
	// The line is written also when the dump could not be: the stall is
	// what must not go unnoticed.
	if path, err := w.dump(loop); err != nil {
		fields = append(fields, "goroutine_dump_error", err.Error())
	} else {
		fields = append(fields, "goroutine_dump", path)
	}
	w.logger.Error("watchdog: work is still running after its time", fields...)
}

// dump returns the file with the stacks that goes with a stall reported
// now: a new one, or the last one written when that was less than
// dumpInterval ago. A dump that could not be written is not remembered, and
// the next stall tries again.
func (w *Watchdog) dump(loop string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.lastDumpAt.IsZero() && time.Since(w.lastDumpAt) < dumpInterval {
		return w.lastDump, nil
	}
	path, err := w.dumpGoroutines(loop)
	if err != nil {
		return "", err
	}
	w.lastDump, w.lastDumpAt = path, time.Now()
	return path, nil
}

// dumpGoroutines writes the stacks of all goroutines to a new file and
// returns its path.
func (w *Watchdog) dumpGoroutines(loop string) (string, error) {
	file, err := os.CreateTemp(w.dumpDir, "watchdog-"+loop+"-*.txt")
	if err != nil {
		return "", err
	}
	// 2: every goroutine with its whole stack, in the form of a panic.
	err = pprof.Lookup("goroutine").WriteTo(file, 2)
	return file.Name(), errors.Join(err, file.Close())
}
