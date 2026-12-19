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

// fakePrometheus answers each query with the series of the first key the
// query contains, and with no series otherwise. A key with @ and a Unix
// time answers an instant query at that time only.
func fakePrometheus(t *testing.T, answers map[string][]map[string]any) prometheus {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query, at := r.URL.Query().Get("query"), r.URL.Query().Get("time")
		result := []map[string]any{}
		for key, found := range answers {
			metric, when, timed := strings.Cut(key, "@")
			if strings.Contains(query, metric) && (!timed || when == at) {
				result = found
				break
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
	w := window{runStart: start.Add(-time.Minute), loadStart: start, loadEnd: start.Add(9 * time.Minute)}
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
		"kube_pod_container_resource_limits":        {instantSeries(wallet, 320*mib)},
		"go_goroutines":                             {rangeSeries(map[string]string{"pod": "bff-1"}, start, flatGoroutines...)},
		"bff_requests_in_flight":                    {rangeSeries(map[string]string{"pod": "bff-1"}, start, inFlight...)},
		"kube_pod_container_status_restarts_total":  {rangeSeries(wallet, start, 0, 0, 1, 1)},
		"kube_pod_container_status_last_terminated": {instantSeries(wallet, 1)},
		"kube_pod_created": {
			instantSeries(map[string]string{"namespace": "data", "pod": "redis-old"}, float64(w.runStart.Unix()-3600)),
			instantSeries(map[string]string{"namespace": "data", "pod": "redis-new"}, float64(w.runStart.Unix()+30)),
		},
		"ledger_invariant_violations":                        {rangeSeries(nil, start, 0, 2, 0)},
		"ledger_reconcile_last_success_timestamp_seconds":    {rangeSeries(nil, start, 20, 75, 10)},
		"dlq_messages_total@" + fmt.Sprint(w.loadEnd.Unix()): {instantSeries(nil, 1)},
		"dlq_messages_total":                                 {instantSeries(nil, 0)},
	})

	o, err := readStand(context.Background(), p, w)
	if err != nil {
		t.Fatal(err)
	}
	if len(o.Memory) != 1 || o.Memory[0].LimitMiB != 320 || measure.Round(o.Memory[0].SlopeMiBPerMin) != 2 || o.Memory[0].PeakMiB < 118 {
		t.Errorf("memory = %+v, want wallet with a limit of 320 MiB, a peak of 118 and a slope of 2 MiB/min", o.Memory)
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

// A run whose wallet-service never checked its ledger has no age of the
// check, and its invariants of 0 are not taken for held.
func TestReadStand_noReconciliation(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	o, err := readStand(context.Background(), fakePrometheus(t, nil), window{runStart: start, loadStart: start, loadEnd: start.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if o.ReconcileAgeWorstS != nil {
		t.Errorf("the oldest check = %v, want none", *o.ReconcileAgeWorstS)
	}
	if _, found := outcomeOf(o, nil, nil, moneyOutcome{}, 0)["reconcile_age_worst_s"]; found {
		t.Error("the outcome has an age of the check the run never saw")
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
