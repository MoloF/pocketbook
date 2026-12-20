package main

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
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
	read := first.Add(2 * time.Minute)
	watch.now = func() time.Time { return read }
	for range 2 {
		if err := watch.read(context.Background()); err != nil {
			t.Fatal(err)
		}
		read = read.Add(alertPoll)
	}
	alerts, err := watch.alerts()
	if err != nil {
		t.Fatal(err)
	}
	if len(alerts) != 2 || alerts[0].Name != "SlowBets" || alerts[1].Name != "OutboxStuck" || alerts[1].Labels != "service=wallet" {
		t.Fatalf("alerts = %+v, want SlowBets, then OutboxStuck of wallet", alerts)
	}
	if want := first.Add(2*time.Minute + alertPoll); !alerts[0].LastSeen.Equal(want) {
		t.Errorf("SlowBets last seen at %s, want %s: the second read", alerts[0].LastSeen, want)
	}
}

// An alert that resolves and fires again is a second alert, with its own
// start: the second may be the run's though the first was not.
func TestAlertWatch_firesAgain(t *testing.T) {
	first := time.Date(2026, 12, 19, 15, 0, 0, 0, time.UTC)
	starts := first
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]alertmanagerAlert{
			{Fingerprint: "a", Labels: map[string]string{"alertname": "ConnectionPoolWaiting", "severity": "warning"}, StartsAt: starts},
		})
	}))
	defer server.Close()

	watch := newAlertWatch(server.URL)
	for _, at := range []time.Time{first, first.Add(10 * time.Minute)} {
		starts = at
		if err := watch.read(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	alerts, err := watch.alerts()
	if err != nil {
		t.Fatal(err)
	}
	if len(alerts) != 2 || !alerts[0].StartsAt.Equal(first) || !alerts[1].StartsAt.Equal(first.Add(10*time.Minute)) {
		t.Errorf("alerts = %+v, want two firings, 10 minutes apart", alerts)
	}
}

// A run counts an alert that began to fire in its load, and an alert of the
// run before only while it outlives the load.
func TestFiredAlert_judged(t *testing.T) {
	loadStart := time.Date(2026, 12, 19, 22, 4, 0, 0, time.UTC)
	loadEnd := loadStart.Add(30 * time.Minute)
	tests := []struct {
		name     string
		alert    string
		starts   time.Time
		lastSeen time.Time
		want     bool
	}{
		{name: "fires in the load", starts: loadStart.Add(time.Minute), lastSeen: loadStart.Add(5 * time.Minute), want: true},
		{name: "fires as the load starts", starts: loadStart, lastSeen: loadStart, want: true},
		{name: "fires just after the load", starts: loadEnd.Add(5 * time.Second), lastSeen: loadEnd.Add(10 * time.Second), want: true},
		{name: "inherited, resolved in the load", starts: loadStart.Add(-5 * time.Minute), lastSeen: loadStart.Add(10 * time.Second)},
		{name: "inherited, resolved before it", starts: loadStart.Add(-5 * time.Minute), lastSeen: loadStart.Add(-time.Minute)},
		{name: "inherited, firing at the end", starts: loadStart.Add(-5 * time.Minute), lastSeen: loadEnd.Add(10 * time.Second), want: true},
		{name: "inherited, firing just at the end", starts: loadStart.Add(-5 * time.Minute), lastSeen: loadEnd, want: true},
		// The rules of growth look back 35 minutes: within a steady of 30
		// they judged the run before as well.
		{name: "a growth over the run before", alert: "MemoryGrowing", starts: loadStart.Add(time.Minute), lastSeen: loadEnd},
		{name: "a growth late in the load", alert: "GoroutinesGrowing", starts: loadStart.Add(11 * time.Minute), lastSeen: loadEnd},
		{name: "a growth over the load alone", alert: "GoroutinesGrowing", starts: loadStart.Add(36 * time.Minute), lastSeen: loadEnd.Add(10 * time.Minute), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name := cmp.Or(tt.alert, "ConnectionPoolWaiting")
			a := firedAlert{Name: name, StartsAt: tt.starts, LastSeen: tt.lastSeen}
			if got := a.judged(loadStart, loadEnd); got != tt.want {
				t.Errorf("judged = %v, want %v", got, tt.want)
			}
			if got := len(judgedAlerts([]firedAlert{a}, loadStart, loadEnd)) == 1; got != tt.want {
				t.Errorf("judgedAlerts kept it: %v, want %v", got, tt.want)
			}
		})
	}
}

// The read after the watch has stopped sees an alert still firing when the
// load ended, though the loop's last read came before its end.
func TestAlertWatch_lastRead(t *testing.T) {
	starts := time.Date(2026, 12, 19, 22, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]alertmanagerAlert{
			{Fingerprint: "a", Labels: map[string]string{"alertname": "ContainerNearMemoryLimit", "severity": "warning"}, StartsAt: starts},
		})
	}))
	defer server.Close()

	loadStart, loadEnd := starts.Add(5*time.Minute), starts.Add(35*time.Minute)
	read := loadEnd.Add(-time.Second)
	watch := newAlertWatch(server.URL)
	watch.now = func() time.Time { return read }
	ctx, cancel := context.WithCancel(context.Background())
	running := make(chan struct{})
	go func() {
		defer close(running)
		watch.run(ctx)
	}()
	// The loop reads at once, a second before the end of the load.
	for {
		if alerts, _ := watch.alerts(); len(alerts) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-running
	read = loadEnd.Add(time.Second)
	watch.last(context.Background())

	alerts, err := watch.alerts()
	if err != nil {
		t.Fatal(err)
	}
	if len(alerts) != 1 || !alerts[0].judged(loadStart, loadEnd) {
		t.Errorf("alerts = %+v, want the alert of the run before, judged: it fired past the end", alerts)
	}
}

// The read after the run is tried again when it fails: the alerts are left
// unread only when all its tries fail.
func TestAlertWatch_lastTries(t *testing.T) {
	tests := []struct {
		name    string
		failing int32
		wantErr bool
	}{
		{name: "two failed reads, then one", failing: 2},
		{name: "every read failed", failing: lastTries, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if reads.Add(1) <= tt.failing {
					http.Error(w, "busy", http.StatusServiceUnavailable)
					return
				}
				_ = json.NewEncoder(w).Encode([]alertmanagerAlert{
					{Fingerprint: "a", Labels: map[string]string{"alertname": "SlowBets", "severity": "warning"}, StartsAt: time.Now()},
				})
			}))
			defer server.Close()

			watch := newAlertWatch(server.URL)
			watch.retry = time.Millisecond
			close(watch.done)
			watch.last(context.Background())

			alerts, err := watch.alerts()
			if (err != nil) != tt.wantErr {
				t.Errorf("error %v after %d reads, want one: %v", err, reads.Load(), tt.wantErr)
			}
			if !tt.wantErr && len(alerts) != 1 {
				t.Errorf("alerts = %+v, want the one of the read that answered", alerts)
			}
			if got := reads.Load(); got != min(tt.failing+1, lastTries) {
				t.Errorf("%d reads, want %d", got, min(tt.failing+1, lastTries))
			}
		})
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

// growthWindows finds in a rule of growth the windows its slope looks back
// over: the minimum of a short window, deriv over the subquery of those
// minima.
var growthWindows = regexp.MustCompile(`\[(\d+[smh]):?\]\)\[(\d+[smh]):\d+[smh]\]\)`)

// The lookback held for the rules of growth is what their rules in
// infra/alerts/rules.yaml look back over from the moment they fire: the
// subquery deriv reads, the window of each minimum before it, and the for
// of the rule. Every rule of growth has one, and none is held for another.
func TestGrowthLookback_rules(t *testing.T) {
	data, err := os.ReadFile("../../infra/alerts/rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Groups []struct {
			Rules []struct {
				Alert string `yaml:"alert"`
				Expr  string `yaml:"expr"`
				For   string `yaml:"for"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	found := map[string]time.Duration{}
	for _, group := range file.Groups {
		for _, rule := range group.Rules {
			if rule.Alert == "" || !strings.Contains(rule.Expr, "deriv(") {
				continue
			}
			windows := growthWindows.FindStringSubmatch(rule.Expr)
			if windows == nil {
				t.Errorf("%s: no window of minima and subquery of deriv in %q", rule.Alert, rule.Expr)
				continue
			}
			lookback := parseDuration(t, windows[1]) + parseDuration(t, windows[2])
			if rule.For != "" {
				lookback += parseDuration(t, rule.For)
			}
			found[rule.Alert] = lookback
		}
	}
	for name, lookback := range found {
		if held, ok := growthLookback[name]; !ok || held != lookback {
			t.Errorf("%s looks back %s in its rule, growthLookback holds %s", name, lookback, held)
		}
	}
	for name := range growthLookback {
		if _, ok := found[name]; !ok {
			t.Errorf("growthLookback holds %s, which is no rule of growth in infra/alerts/rules.yaml", name)
		}
	}
}

func parseDuration(t *testing.T, text string) time.Duration {
	t.Helper()
	d, err := time.ParseDuration(text)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
