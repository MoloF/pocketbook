package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// fakePrometheus answers each query with the series of the first key the
// query contains, and with no series otherwise.
func fakePrometheus(t *testing.T, answers map[string][]map[string]any) prometheus {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		result := []map[string]any{}
		for key, found := range answers {
			if strings.Contains(query, key) {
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
// in flight, a restart killed for memory, the invariants and the dead
// letters.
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
		"ledger_invariant_violations":               {rangeSeries(nil, start, 0, 2, 0)},
		"dlq_messages_total":                        {instantSeries(nil, 2.4)},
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
	if len(o.Restarts) != 1 || o.Restarts[0].Restarts != 1 || !o.Restarts[0].OOMKilled {
		t.Errorf("restarts = %+v, want wallet once, killed for memory", o.Restarts)
	}
	if o.InvariantViolations != 2 || o.DeadLetters != 2 {
		t.Errorf("invariants %v, dead letters %v; want 2 and 2", o.InvariantViolations, o.DeadLetters)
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
