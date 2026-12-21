package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// alertPoll is how often the alerts of Alertmanager are read during a run:
// an alert that fires and resolves between two reads is missed, and the
// shortest rule fires for a minute at least.
const alertPoll = 10 * time.Second

// lastTries is how many times the read after the run is tried before the
// alerts are left unread, a third of alertPoll apart. A read may last the
// client's timeout of 10 s, so the tries take about 37 s at worst: three
// timeouts and two pauses.
const lastTries = 3

// firedAlert is an alert with a severity that Alertmanager held during the
// run.
type firedAlert struct {
	Name     string    `json:"name"`
	Severity string    `json:"severity"`
	StartsAt time.Time `json:"starts_at"`
	// LastSeen is the last read of the watch that found it firing.
	LastSeen time.Time `json:"last_seen"`
	// Labels tell the alerts of one name apart: the pod, the group.
	Labels string `json:"labels"`
}

// growthLookback is how far back the rules of growth look from the moment
// they fire, in infra/alerts/rules.yaml: the slope of half an hour of the
// minima of five minutes. Such an alert that fired within this of the
// load's start judged the load before it as well: in steady, the run
// before, whose load was another. A growth during the load is the floor
// slopes' to judge, which see the load alone.
var growthLookback = map[string]time.Duration{
	"MemoryGrowing":     35 * time.Minute,
	"GoroutinesGrowing": 35 * time.Minute,
}

// before tells whether the alert judged a window that began before the
// load: a rule of growth that fired within its lookback of the load's start.
func (a firedAlert) before(loadStart time.Time) bool {
	lookback, growth := growthLookback[a.Name]
	return growth && a.StartsAt.Add(-lookback).Before(loadStart)
}

// judged tells whether the alert counts against a run whose load ran from
// loadStart to loadEnd. One that began to fire once the load began is the
// run's, the few seconds after its end included: a rule looks back over
// minutes. One already firing when the load began is the last run's, unless
// it was still firing when the load ended. A rule of growth whose window
// reached before the load counts in neither case.
func (a firedAlert) judged(loadStart, loadEnd time.Time) bool {
	if a.before(loadStart) {
		return false
	}
	return !a.StartsAt.Before(loadStart) || !a.LastSeen.Before(loadEnd)
}

// judgedAlerts are the alerts a run is judged by, in their order.
func judgedAlerts(alerts []firedAlert, loadStart, loadEnd time.Time) []firedAlert {
	var judged []firedAlert
	for _, a := range alerts {
		if a.judged(loadStart, loadEnd) {
			judged = append(judged, a)
		}
	}
	return judged
}

// alertWatch reads the alerts of Alertmanager until its context ends and
// keeps every one with a severity: the alerts the stand notifies about.
// The test alert of infra/check.sh has none.
type alertWatch struct {
	url    string
	client *http.Client
	now    func() time.Time
	// retry is the pause between the tries of the last read.
	retry time.Duration

	// done is closed when run returns.
	done chan struct{}

	mu    sync.Mutex
	fired map[string]firedAlert
	// misses counts the reads that failed in a row; failed is the error of
	// the read that made them a minute, longer than the shortest rule fires.
	misses int
	failed error
}

func newAlertWatch(address string) *alertWatch {
	return &alertWatch{
		url: address, client: &http.Client{Timeout: 10 * time.Second}, now: time.Now, retry: alertPoll / lastTries,
		done: make(chan struct{}), fired: map[string]firedAlert{},
	}
}

// run reads the alerts every alertPoll until ctx ends.
func (w *alertWatch) run(ctx context.Context) {
	defer close(w.done)
	ticker := time.NewTicker(alertPoll)
	defer ticker.Stop()
	for {
		err := w.read(ctx)
		w.mu.Lock()
		switch {
		case err == nil:
			w.misses = 0
		case ctx.Err() == nil:
			w.misses++
			if time.Duration(w.misses)*alertPoll >= time.Minute {
				w.failed = err
			}
		}
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// last reads the alerts once more, once run has returned, so that an alert
// still firing when the load ended is seen after its end: run's last read
// may have come before it, or been cut off by the stop. When every one of
// its tries fails, the alerts are left unread, as a minute of failed reads
// leaves them in run.
func (w *alertWatch) last(ctx context.Context) {
	<-w.done
	var err error
	for try := range lastTries {
		if try > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(w.retry):
			}
		}
		if err = w.read(ctx); err == nil {
			return
		}
	}
	w.mu.Lock()
	w.failed = err
	w.mu.Unlock()
}

// alertmanagerAlert is an alert as /api/v2/alerts answers it.
type alertmanagerAlert struct {
	Fingerprint string            `json:"fingerprint"`
	Labels      map[string]string `json:"labels"`
	StartsAt    time.Time         `json:"startsAt"`
}

func (w *alertWatch) read(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, w.url+"/api/v2/alerts?active=true", nil)
	if err != nil {
		return err
	}
	response, err := w.client.Do(request)
	if err != nil {
		return fmt.Errorf("read the alerts of Alertmanager: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("read the alerts of Alertmanager: status %d", response.StatusCode)
	}
	var alerts []alertmanagerAlert
	if err := json.NewDecoder(response.Body).Decode(&alerts); err != nil {
		return fmt.Errorf("read the alerts of Alertmanager: %w", err)
	}
	now := w.now().UTC()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range alerts {
		severity := a.Labels["severity"]
		if severity == "" {
			continue
		}
		// An alert that resolves and fires again starts anew: each firing
		// is an alert of its own.
		key := a.Fingerprint + "@" + a.StartsAt.String()
		fired, seen := w.fired[key]
		if !seen {
			fired = firedAlert{Name: a.Labels["alertname"], Severity: severity, StartsAt: a.StartsAt, Labels: labelText(a.Labels)}
		}
		fired.LastSeen = now
		w.fired[key] = fired
	}
	return nil
}

// alerts returns the alerts seen, the earliest first, and why the alerts
// could not be read, if they could not: a run that cannot read them cannot
// tell there were none.
func (w *alertWatch) alerts() ([]firedAlert, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	fired := make([]firedAlert, 0, len(w.fired))
	for _, a := range w.fired {
		fired = append(fired, a)
	}
	slices.SortFunc(fired, func(a, b firedAlert) int { return a.StartsAt.Compare(b.StartsAt) })
	return fired, w.failed
}

// labelText writes the labels but the name and the severity, sorted.
func labelText(labels map[string]string) string {
	var parts []string
	for name, value := range labels {
		if name != "alertname" && name != "severity" {
			parts = append(parts, name+"="+value)
		}
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}
