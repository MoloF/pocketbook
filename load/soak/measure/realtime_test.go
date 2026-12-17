package measure

import (
	"strings"
	"testing"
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
`
	got, err := parseRealtimeMetrics(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	want := RealtimeScraped{RSSBytes: 25 * MiB, HeapInuseBytes: 8 * MiB, Goroutines: 230, Connections: 101, LineSelections: 512, ProjectionLag: 0.25, Skipped: 3, WatchdogStalls: 1}
	if got != want {
		t.Errorf("parseRealtimeMetrics = %+v, want %+v", got, want)
	}
	for _, series := range []string{`realtime_connections{kind="guest"} 20`, `realtime_connections{kind="player"} 81`} {
		if _, err := parseRealtimeMetrics(strings.NewReader(strings.Replace(body, series, "", 1))); err == nil {
			t.Errorf("a /metrics without %s was taken", series)
		}
	}
}
