package measure

import (
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// Of feed-simulator the harness reads its process and the stalls of its
// watchdog.
func TestParseFeedMetrics(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    FeedScraped
		wantErr bool
	}{
		{
			name: "every gauge, and no stall",
			text: soaktest.FeedMetricsText,
			want: FeedScraped{RSSBytes: 20 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 21},
		},
		{
			name: "a stall of its publisher",
			text: soaktest.FeedMetricsText + "# TYPE watchdog_stalls_total counter\n" +
				"watchdog_stalls_total{loop=\"feed-publisher\"} 2\n",
			want: FeedScraped{RSSBytes: 20 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 21, WatchdogStalls: 2},
		},
		{name: "no resident memory", text: withoutIn(soaktest.FeedMetricsText, "process_resident_memory_bytes"), wantErr: true},
		{name: "no goroutines", text: withoutIn(soaktest.FeedMetricsText, "go_goroutines"), wantErr: true},
		{name: "no heap given back", text: withoutIn(soaktest.FeedMetricsText, "go_memstats_heap_released_bytes"), wantErr: true},
		{name: "empty response", text: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseFeedMetrics(strings.NewReader(tt.text))
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseFeedMetrics error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseFeedMetrics = %+v, want %+v", got, tt.want)
			}
		})
	}
}
