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

// firedAlert is an alert with a severity that Alertmanager held during the
// run.
type firedAlert struct {
	Name     string    `json:"name"`
	Severity string    `json:"severity"`
	StartsAt time.Time `json:"starts_at"`
	// Labels tell the alerts of one name apart: the pod, the group.
	Labels string `json:"labels"`
}

// alertWatch reads the alerts of Alertmanager until its context ends and
// keeps every one with a severity: the alerts the stand notifies about.
// The test alert of infra/check.sh has none.
type alertWatch struct {
	url    string
	client *http.Client

	mu    sync.Mutex
	fired map[string]firedAlert
	// misses counts the reads that failed in a row; failed is the error of
	// the read that made them a minute, longer than the shortest rule fires.
	misses int
	failed error
}

func newAlertWatch(address string) *alertWatch {
	return &alertWatch{url: address, client: &http.Client{Timeout: 10 * time.Second}, fired: map[string]firedAlert{}}
}

// run reads the alerts every alertPoll until ctx ends.
func (w *alertWatch) run(ctx context.Context) {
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
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, a := range alerts {
		severity := a.Labels["severity"]
		if severity == "" {
			continue
		}
		if _, seen := w.fired[a.Fingerprint]; !seen {
			w.fired[a.Fingerprint] = firedAlert{Name: a.Labels["alertname"], Severity: severity, StartsAt: a.StartsAt, Labels: labelText(a.Labels)}
		}
	}
	return nil
}

// alerts returns the alerts seen, the earliest first, or why the alerts
// could not be read: a run that cannot read them cannot tell there were
// none.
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
