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

// WatchdogConfig configures a Watchdog.
type WatchdogConfig struct {
	// Grace is how long a piece of work may outlive its own time before
	// the watchdog reports it.
	Grace time.Duration
	// DumpDir receives the goroutine dumps; empty means the system's
	// temporary directory.
	DumpDir string
}

// DefaultWatchdogConfig returns the configuration a service starts with.
func DefaultWatchdogConfig() WatchdogConfig {
	return WatchdogConfig{Grace: 5 * time.Second}
}

// Validate checks what the field types alone do not.
func (c WatchdogConfig) Validate() error {
	// With no grace, work that ends exactly on its deadline, as work cut
	// off by that deadline does, would be reported every time.
	if c.Grace <= 0 {
		return errors.New("watchdog grace: must be positive")
	}
	return nil
}

// Watchdog reports hung work in a long-lived loop: a relay iteration, a
// message handler attempt, a background check's pass.
//
// Each piece of work has its own time and is cut off by its context when
// the time runs out. The watchdog catches what that did not stop: work
// still running Grace after its time. It then logs one error line, saves
// every goroutine's stack to a file and counts the stall in
// watchdog_stalls_total.
//
// It watches work, not waiting: a loop sleeping until its next tick or
// waiting for a message is between two pieces of work, and nothing is
// watched then.
//
// Every stall is logged and counted, but the stacks are saved at most once
// per dumpInterval: a stall within that time of the last dump names that
// dump's file in its line.
type Watchdog struct {
	logger  *slog.Logger
	grace   time.Duration
	dumpDir string
	stalls  *prometheus.CounterVec

	// mu guards the last dump's file and time, since stalls are reported
	// from their timers' goroutines. lastDumpAt is zero until the first
	// dump.
	mu         sync.Mutex
	lastDump   string
	lastDumpAt time.Time
}

// dumpInterval is the shortest time between two goroutine dumps. A loop
// whose every piece of work overruns stalls again and again, and a
// whole-process dump per stall would fill the directory. One dump shows
// what hangs; the next is worth having once things had time to change.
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

// Collectors returns the watchdog's metrics, for Telemetry.Register.
func (w *Watchdog) Collectors() []prometheus.Collector {
	return []prometheus.Collector{w.stalls}
}

// Begin marks the start of a piece of work in the named loop, which has
// timeout to finish. The returned function marks the end of the work and
// must be called, whether the work succeeded or not.
//
// loop is a short name fixed in the code, such as "outbox-relay": it labels
// the metric and is part of the dump file's name.
//
// Work that has not ended after timeout and the grace is reported once,
// however long it then goes on.
func (w *Watchdog) Begin(loop string, timeout time.Duration) (end func()) {
	// The series exists from the first piece of work, so zero stalls shows
	// on /metrics as a value rather than an absent metric.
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
	// The line is written even when the dump fails: the stall must not go
	// unnoticed.
	if path, err := w.dump(loop); err != nil {
		fields = append(fields, "goroutine_dump_error", err.Error())
	} else {
		fields = append(fields, "goroutine_dump", path)
	}
	w.logger.Error("watchdog: work is still running after its time", fields...)
}

// dump returns the stack file for a stall reported now: a new one, or the
// last one when it is less than dumpInterval old. A failed dump is not
// remembered, and the next stall tries again.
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

// dumpGoroutines writes every goroutine's stack to a new file and returns
// its path.
func (w *Watchdog) dumpGoroutines(loop string) (string, error) {
	file, err := os.CreateTemp(w.dumpDir, "watchdog-"+loop+"-*.txt")
	if err != nil {
		return "", err
	}
	// 2: every goroutine with its whole stack, formatted as in a panic.
	err = pprof.Lookup("goroutine").WriteTo(file, 2)
	return file.Name(), errors.Join(err, file.Close())
}
