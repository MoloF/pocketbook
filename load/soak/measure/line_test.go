package measure

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// lineMetricsText is a whole /metrics of a line-service that is well: a line
// of 500 selections and a catalog synced a moment ago.
var lineMetricsText = fmt.Sprintf(soaktest.LineMetricsFormat, 500, 1.7965e+09)

// The harness reads of line-service what its budgets are written in: the
// process, the line it holds, the sync of the catalog, the lag of its
// consumer and the stalls of its watchdog. A gauge that is gone is an error,
// as with the service.
func TestParseLineMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    LineScraped
		wantErr bool
	}{
		{
			name: "every gauge",
			text: lineMetricsText,
			want: LineScraped{
				RSSBytes: 40 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 44, Selections: 500,
				WatchdogStalls: 3, ConsumerLag: 7, CatalogSynced: 1.7965e+09,
			},
		},
		{
			// Before the first sync there is no watchdog of it either, and
			// the consumer has no series before it holds a partition.
			name: "a catalog that was never synced and a consumer that holds nothing",
			text: strings.Replace(
				withoutIn(withoutIn(lineMetricsText, "kafka_consumer_lag"), "watchdog_stalls_total"),
				"catalog_synced_timestamp_seconds 1.7965e+09", "catalog_synced_timestamp_seconds 0", 1),
			want: LineScraped{RSSBytes: 40 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 44, Selections: 500},
		},
		{
			// The consumer of the feed counts what it sent to the dead-letter
			// topics, a series a topic, from the first one on.
			name: "dead letters of the consumer of the feed, added up",
			text: lineMetricsText + "# TYPE dlq_messages_total counter\n" +
				"dlq_messages_total{group=\"line\",topic=\"feed.odds\"} 2\n" +
				"dlq_messages_total{group=\"line\",topic=\"feed.results\"} 1\n",
			want: LineScraped{
				RSSBytes: 40 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 44, Selections: 500,
				WatchdogStalls: 3, ConsumerLag: 7, CatalogSynced: 1.7965e+09, DeadLetters: 3,
			},
		},
		{name: "no resident memory", text: withoutIn(lineMetricsText, "process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: withoutIn(lineMetricsText, "go_goroutines"), wantErr: true},
		{name: "no free heap", text: withoutIn(lineMetricsText, "go_memstats_heap_idle_bytes"), wantErr: true},
		{name: "no selections", text: withoutIn(lineMetricsText, "line_selections"), wantErr: true},
		{name: "no sync of the catalog", text: withoutIn(lineMetricsText, "catalog_synced_timestamp_seconds"), wantErr: true},
		{name: "not the Prometheus text format", text: "<html>busy</html>", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseLineMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseLineMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseLineMetrics = %+v, want %+v", got, tt.want)
			}
		})
	}
}
