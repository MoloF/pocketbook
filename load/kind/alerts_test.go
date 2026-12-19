package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The watch keeps every alert with a severity once, by its fingerprint, and
// leaves the test alert of the stand, which has none.
func TestAlertWatch(t *testing.T) {
	first := time.Date(2026, 12, 19, 15, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/alerts" || r.URL.Query().Get("active") != "true" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode([]alertmanagerAlert{
			{Fingerprint: "b", Labels: map[string]string{"alertname": "OutboxStuck", "severity": "critical", "service": "wallet"}, StartsAt: first.Add(time.Minute)},
			{Fingerprint: "a", Labels: map[string]string{"alertname": "SlowBets", "severity": "warning"}, StartsAt: first},
			{Fingerprint: "c", Labels: map[string]string{"alertname": "StandCheck"}, StartsAt: first},
		})
	}))
	defer server.Close()

	watch := newAlertWatch(server.URL)
	for range 2 {
		if err := watch.read(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	alerts, err := watch.alerts()
	if err != nil {
		t.Fatal(err)
	}
	if len(alerts) != 2 || alerts[0].Name != "SlowBets" || alerts[1].Name != "OutboxStuck" || alerts[1].Labels != "service=wallet" {
		t.Errorf("alerts = %+v, want SlowBets, then OutboxStuck of wallet", alerts)
	}
}

// A run stops its watch with its context, and the watch stops at once.
func TestAlertWatch_stops(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("[]"))
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		newAlertWatch(server.URL).run(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the watch did not stop with its context")
	}
}
