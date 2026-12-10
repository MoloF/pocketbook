package app

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/obs"
)

var errHung = errors.New("the database of the test hung")

// hungDatabase is a database whose queries do not return, whatever their
// context says, until the test lets them: what the timeout of a check
// cannot stop.
type hungDatabase struct {
	letGo chan struct{}
}

func (d *hungDatabase) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	<-d.letGo
	return pgconn.CommandTag{}, errHung
}

func (d *hungDatabase) Query(context.Context, string, ...any) (pgx.Rows, error) {
	<-d.letGo
	return nil, errHung
}

func (d *hungDatabase) QueryRow(context.Context, string, ...any) pgx.Row {
	<-d.letGo
	return hungRow{}
}

type hungRow struct{}

func (hungRow) Scan(...any) error { return errHung }

// lockedLog is a log the watchdog writes to from the goroutine of its timer
// while the test reads it.
type lockedLog struct {
	mu   sync.Mutex
	text []byte
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text = append(l.text, p...)
	return len(p), nil
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.text)
}

// A check is cut off by its timeout. One that goes on all the same is
// reported by the watchdog once the grace has passed too: until this stage
// such a check hung unseen. The test runs on the clock of synctest and
// "waits" the half minute without taking it.
func TestHungCheckIsReportedByTheWatchdog(t *testing.T) {
	const (
		timeout = 30 * time.Second
		grace   = 5 * time.Second
	)
	synctest.Test(t, func(t *testing.T) {
		log := &lockedLog{}
		logger := slog.New(slog.NewJSONHandler(log, nil))
		watchdog, err := obs.NewWatchdog(logger, obs.WatchdogConfig{Grace: grace, DumpDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		registry := prometheus.NewRegistry()
		registry.MustRegister(watchdog.Collectors()...)
		stalls := func() float64 {
			families, err := registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			for _, family := range families {
				for _, series := range family.GetMetric() {
					for _, label := range series.GetLabel() {
						if family.GetName() == "watchdog_stalls_total" && label.GetName() == "loop" && label.GetValue() == watchdogLoop {
							return series.GetCounter().GetValue()
						}
					}
				}
			}
			return 0
		}

		checks := newReconciler(nil, time.Minute, timeout, logger, watchdog)
		database := &hungDatabase{letGo: make(chan struct{})}
		checks.pool = database

		checked := make(chan struct{})
		go func() {
			defer close(checked)
			checks.check(context.Background())
		}()

		// The timeout has passed and the grace has an instant to go: the
		// check may still end in its time.
		time.Sleep(timeout + grace - time.Nanosecond)
		synctest.Wait()
		if log.String() != "" || stalls() != 0 {
			t.Fatalf("before the grace has passed the watchdog wrote %q and counted %v stalls, want nothing and 0", log.String(), stalls())
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		lines := logLines(t, log.String())
		if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["loop"] != watchdogLoop {
			t.Errorf("the watchdog wrote %v, want one ERROR line of the loop %s", lines, watchdogLoop)
		}
		if got := stalls(); got != 1 {
			t.Errorf("watchdog_stalls_total{loop=%q} = %v, want 1", watchdogLoop, got)
		}

		close(database.letGo)
		<-checked
	})
}
