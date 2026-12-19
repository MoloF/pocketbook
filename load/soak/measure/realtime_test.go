package measure

import (
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// What the harness reads of realtime-service: the gauges must be there; the
// skipped messages and the stalls add up over their series.
func TestParseRealtimeMetrics(t *testing.T) {
	body := `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 2.62144e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_goroutines gauge
go_goroutines 230
# TYPE realtime_connections gauge
realtime_connections{kind="guest"} 20
realtime_connections{kind="player"} 81
# TYPE line_selections gauge
line_selections 512
# TYPE projection_lag_seconds gauge
projection_lag_seconds{projection="line"} 0.25
# TYPE realtime_messages_skipped_total counter
realtime_messages_skipped_total{reason="invalid",topic="bet.events"} 2
realtime_messages_skipped_total{reason="no_event_type",topic="line.odds"} 1
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="realtime-hub"} 1
` + soaktest.RuntimeReserveText
	got, err := parseRealtimeMetrics(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	want := RealtimeScraped{RSSBytes: 25 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 230, Connections: 101, LineSelections: 512, ProjectionLag: 0.25, Skipped: 3, WatchdogStalls: 1}
	if got != want {
		t.Errorf("parseRealtimeMetrics = %+v, want %+v", got, want)
	}
	for _, series := range []string{`realtime_connections{kind="guest"} 20`, `realtime_connections{kind="player"} 81`, "go_memstats_stack_inuse_bytes 1.572864e+06"} {
		if _, err := parseRealtimeMetrics(strings.NewReader(strings.Replace(body, series, "", 1))); err == nil {
			t.Errorf("a /metrics without %s was taken", series)
		}
	}
}

// The slope of realtime-service is taken of its goroutines less two for
// every connection: connections that come and go are no growth, while a
// goroutine left behind still fails the run.
func TestRealtimeOutcome_goroutines(t *testing.T) {
	run := 5 * time.Minute
	halfway := func(at time.Duration) float64 {
		if at >= 200*time.Second {
			return 122
		}
		return 120
	}
	tests := []struct {
		name        string
		connections func(at time.Duration) float64
		leak        float64
		// rawAbove says the goroutines themselves climb above the budget,
		// for the case to mean something.
		rawAbove  bool
		wantAbove bool
	}{
		{name: "connections from 120 to 122 halfway", connections: halfway, rawAbove: true},
		{name: "connections that come and go", connections: func(time.Duration) float64 { return 121 }},
		{name: "a leak of 1.5 a minute", connections: halfway, leak: 1.5, rawAbove: true, wantAbove: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jitter := noise(2)
			var samples []ChainSample
			var raw []Point
			for at := time.Duration(0); at < run; at += 5 * time.Second {
				connections := tt.connections(at) + jitter()
				goroutines := 29 + tt.leak*at.Minutes() + goroutinesPerConnection*connections
				samples = append(samples, ChainSample{At: at, Realtime: &RealtimeScraped{
					RSSBytes: 30 * MiB, HeapInuseBytes: 8 * MiB, Goroutines: goroutines, Connections: connections,
				}})
				raw = append(raw, Point{At: at, Value: goroutines})
			}
			if rawSlope, _, _ := goroutineSlope(raw, run); tt.rawAbove && rawSlope <= 1 {
				t.Fatalf("the goroutines themselves have the slope %.2f, want above 1 for the test to mean something", rawSlope)
			}
			var o RealtimeOutcome
			if err := o.fromSamples(samples, run); err != nil {
				t.Fatal(err)
			}
			if above := o.GoroutinesSlopePerMin > 1; above != tt.wantAbove {
				t.Fatalf("the slope of realtime-service is %.2f a minute; want above the budget of 1: %v", o.GoroutinesSlopePerMin, tt.wantAbove)
			}
			if !tt.wantAbove && (o.GoroutinesFloorStart != 29 || o.GoroutinesFloorEnd != 29) {
				t.Fatalf("the floor is %v at the start and %v at the end, want 29 at both, the goroutines of no connection", o.GoroutinesFloorStart, o.GoroutinesFloorEnd)
			}
		})
	}
}
