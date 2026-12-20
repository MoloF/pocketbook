package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// fakePrometheus answers each query with the series of a key the query
// contains, and with no series otherwise. A key with @ and a Unix time
// answers an instant query at that time only, before the same key without
// a time.
func fakePrometheus(t *testing.T, answers map[string][]map[string]any) prometheus {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query, at := r.URL.Query().Get("query"), r.URL.Query().Get("time")
		result := []map[string]any{}
		matched := ""
		for key, found := range answers {
			metric, when, timed := strings.Cut(key, "@")
			if strings.Contains(query, metric) && (!timed || when == at) && len(key) > len(matched) {
				result, matched = found, key
			}
		}
		kind := "matrix"
		if r.URL.Path == "/api/v1/query" {
			kind = "vector"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
	}))
	t.Cleanup(server.Close)
	return newPrometheus(server.URL)
}

// rangeSeries is a series of a range query: a value every scrape from from.
func rangeSeries(labels map[string]string, from time.Time, values ...float64) map[string]any {
	pairs := make([][2]any, len(values))
	for i, v := range values {
		pairs[i] = [2]any{float64(from.Add(time.Duration(i) * scrapeStep).Unix()), fmt.Sprint(v)}
	}
	return map[string]any{"metric": labels, "values": pairs}
}

func instantSeries(labels map[string]string, value float64) map[string]any {
	return map[string]any{"metric": labels, "value": [2]any{float64(0), fmt.Sprint(value)}}
}

// readStand turns the series into the outcome: the memory of a container
// against its limit and its slope, the goroutines of BFF less its requests
// in flight, a restart killed for memory and a pod made during the run, the
// invariants with the age of their check, and a dead letter whose series
// was born at 1 during the run.
func TestReadStand(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	// Longer than the span of the floor of the memory, which its slope is of.
	w := window{runStart: start.Add(-time.Minute), loadStart: start, loadEnd: start.Add(21 * time.Minute)}
	samples := int(w.load()/scrapeStep) + 1
	growing := make([]float64, samples)
	flatGoroutines, inFlight := make([]float64, samples), make([]float64, samples)
	for i := range growing {
		// 2 MiB a minute: 1/6 MiB a scrape.
		growing[i] = (100 + float64(i)/6) * mib
		flatGoroutines[i] = 40 + float64(i%2)*30
		inFlight[i] = float64(i%2) * 30
	}
	wallet := map[string]string{"namespace": "pocketbook", "pod": "wallet-1", "container": "wallet"}
	p := fakePrometheus(t, map[string][]map[string]any{
		"container_memory_working_set_bytes":        {rangeSeries(wallet, start, growing...)},
		"container_memory_rss":                      {rangeSeries(wallet, start, 80*mib, 90*mib, 85*mib)},
		"kube_pod_container_resource_limits":        {instantSeries(wallet, 320*mib)},
		"go_goroutines":                             {rangeSeries(map[string]string{"pod": "bff-1"}, start, flatGoroutines...)},
		"bff_requests_in_flight":                    {rangeSeries(map[string]string{"pod": "bff-1"}, start, inFlight...)},
		"kube_pod_container_status_restarts_total":  {rangeSeries(wallet, start, 0, 0, 1, 1)},
		"kube_pod_container_status_last_terminated": {instantSeries(wallet, 1)},
		"kube_pod_created": {
			instantSeries(map[string]string{"namespace": "data", "pod": "redis-old"}, float64(w.runStart.Unix()-3600)),
			instantSeries(map[string]string{"namespace": "data", "pod": "redis-new"}, float64(w.runStart.Unix()+30)),
		},
		"ledger_invariant_violations": {rangeSeries(nil, start, 0, 2, 0)},
		// No check yet, then one 70 s old at 5 s, then one at 10 s.
		"ledger_reconcile_last_success_timestamp_seconds":    {rangeSeries(nil, start, 0, float64(start.Unix()-70), float64(start.Unix()))},
		"dlq_messages_total@" + fmt.Sprint(w.loadEnd.Unix()): {instantSeries(nil, 1)},
		"dlq_messages_total": {instantSeries(nil, 0)},
	})

	o, err := readStand(context.Background(), p, w)
	if err != nil {
		t.Fatal(err)
	}
	if len(o.Memory) != 1 || o.Memory[0].LimitMiB != 320 || measure.Round(o.Memory[0].SlopeMiBPerMin) != 2 || o.Memory[0].PeakMiB < 118 {
		t.Errorf("memory = %+v, want wallet with a limit of 320 MiB, a peak of 118 and a slope of 2 MiB/min", o.Memory)
	}
	if len(o.Memory) == 1 && o.Memory[0].RSSPeakMiB != 90 {
		t.Errorf("RSS peak = %v MiB, want 90", o.Memory[0].RSSPeakMiB)
	}
	if len(o.Goroutines) != 1 || o.Goroutines[0].SlopePerMin != 0 || o.Goroutines[0].FloorEnd != 40 {
		t.Errorf("goroutines = %+v, want BFF flat at 40 once its requests are taken away", o.Goroutines)
	}
	wantRestarts := []restart{{Container: "data/redis-new", Restarts: 1, Created: true}, {Container: "pocketbook/wallet-1/wallet", Restarts: 1, OOMKilled: true}}
	if !reflect.DeepEqual(o.Restarts, wantRestarts) {
		t.Errorf("restarts = %+v, want %+v", o.Restarts, wantRestarts)
	}
	if o.InvariantViolations != 2 || o.ReconcileAgeWorstS == nil || *o.ReconcileAgeWorstS != 75 {
		t.Errorf("invariants %v, the oldest check %v; want 2 and 75 s", o.InvariantViolations, o.ReconcileAgeWorstS)
	}
	if o.DeadLetters != 1 {
		t.Errorf("dead letters = %v, want the 1 of the series born during the run", o.DeadLetters)
	}
}

// A run too short for a check that saw none has no age of the check; a run
// long enough for one fails the budget, and says that no check ran.
func TestReadStand_noReconciliation(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	budgets := Budgets{ReconcileAgeWorstS: ptr(180)}
	for _, tt := range []struct {
		run  time.Duration
		want []breach
	}{
		{run: time.Minute, want: []breach{{Budget: "reconcile_age_worst_s", Limit: 180, Unmeasured: true}}},
		{run: 5 * time.Minute, want: []breach{{Budget: "reconcile_age_worst_s", Limit: 180, Value: 300, Where: "no check of the ledger during the run"}}},
	} {
		o, err := readStand(context.Background(), fakePrometheus(t, nil), window{runStart: start, loadStart: start, loadEnd: start.Add(tt.run)})
		if err != nil {
			t.Fatal(err)
		}
		if got := judge(budgets, outcomeOf(o, nil, nil, moneyOutcome{}, 0), nil); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("a run of %s with no check: %+v, want %+v", tt.run, got, tt.want)
		}
	}
}

func TestLess(t *testing.T) {
	points := []measure.Point{{At: 0, Value: 50}, {At: scrapeStep, Value: 60}}
	other := []measure.Point{{At: scrapeStep, Value: 5}}
	got := less(points, other, 2)
	if got[0].Value != 50 || got[1].Value != 50 {
		t.Errorf("less = %v, want 50 and 50", got)
	}
}

// The age of the check counts from the first check of the run: before it
// the service shows 0, no check. A run long enough for a check that saw
// none fails with the whole run as the age; a shorter one cannot tell.
func TestReconcileAge(t *testing.T) {
	origin := time.Unix(1_800_000_000, 0)
	ages := func(values ...float64) []measure.Point {
		points := make([]measure.Point, len(values))
		for i, v := range values {
			points[i] = measure.Point{At: time.Duration(i*5) * time.Second, Value: v}
		}
		return points
	}
	start := float64(origin.Unix())
	tests := []struct {
		name      string
		checks    []measure.Point
		run       time.Duration
		wantWorst *float64
		wantNever bool
	}{
		{name: "checked before the run", checks: ages(start-30, start-30, start+5), run: 5 * time.Minute, wantWorst: ptr(35)},
		{name: "zeros before the first check", checks: ages(0, 0, start+10), run: 5 * time.Minute, wantWorst: ptr(0)},
		{name: "no check in a long run", checks: ages(0, 0, 0), run: 5 * time.Minute, wantWorst: ptr(300), wantNever: true},
		{name: "no sample in a long run", run: 3 * time.Minute, wantWorst: ptr(180), wantNever: true},
		{name: "no check in a short run", checks: ages(0, 0), run: 90 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worst, never := reconcileAge(tt.checks, origin, tt.run)
			if never != tt.wantNever || (worst == nil) != (tt.wantWorst == nil) || (worst != nil && *worst != *tt.wantWorst) {
				t.Errorf("reconcileAge = %v, %v; want %v, %v", deref(worst), never, deref(tt.wantWorst), tt.wantNever)
			}
		})
	}
}

func deref(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

// The slope of a container's memory is that of its floor: a saw of 60 MiB
// either way with a tooth of five minutes, Tempo's, whose raw slope breaks
// the budget of 2 MiB a minute, moves it not; a leak under the same saw
// shows at its rate and breaks it.
func TestMemoryFloor(t *testing.T) {
	const budget = 2.0
	load := 30 * time.Minute
	tests := []struct {
		name      string
		leak      float64 // MiB a minute
		saw       float64 // MiB either way
		wantBreak bool
	}{
		{name: "a saw alone", saw: 60},
		{name: "a leak under the saw", leak: 2.5, saw: 60, wantBreak: true},
		{name: "a leak alone", leak: 2.5, wantBreak: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var points []measure.Point
			for at := time.Duration(0); at <= load; at += scrapeStep {
				// Up by 2*saw over five minutes, then back at once.
				tooth := float64(at%(5*time.Minute)) / float64(5*time.Minute)
				value := 200 + tt.leak*at.Minutes() + tt.saw*(2*tooth-1)
				points = append(points, measure.Point{At: at, Value: value})
			}
			slope, _ := measure.TheilSen(memoryFloor(points, load))
			if got := slope > budget; got != tt.wantBreak {
				t.Errorf("slope %.2f MiB/min breaks the budget of %v: %v, want %v", slope, budget, got, tt.wantBreak)
			}
			if raw, _ := measure.TheilSen(measure.LastTwoThirds(points, load)); tt.leak == 0 && tt.saw > 0 && raw <= budget {
				t.Errorf("the raw slope of the saw is %.2f MiB/min, within the budget: the case shows nothing", raw)
			}
		})
	}
}
