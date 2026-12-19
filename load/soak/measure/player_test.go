package measure

import (
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// player-service is followed by its process, its outbox and its pool: every
// gauge must be in its /metrics.
func TestParsePlayerMetrics(t *testing.T) {
	body := `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 3.145728e+07
# TYPE go_goroutines gauge
go_goroutines 41
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_memstats_heap_alloc_bytes gauge
go_memstats_heap_alloc_bytes 6.291456e+06
# TYPE outbox_oldest_age_seconds gauge
outbox_oldest_age_seconds 0.25
# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections{pool="player"} 2
# TYPE db_pool_max_connections gauge
db_pool_max_connections{pool="player"} 5
# TYPE db_pool_acquire_wait_seconds_total counter
db_pool_acquire_wait_seconds_total{pool="player"} 0.5
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="outbox-relay"} 1
` + soaktest.RuntimeReserveText
	got, err := parsePlayerMetrics(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	want := PlayerScraped{RSSBytes: 31457280, Goroutines: 41, HeapInuseBytes: 8388608, HeapAllocBytes: 6291456, RuntimeReserveBytes: 3.5 * MiB, WatchdogStalls: 1, OutboxAge: 0.25, PoolAcquired: 2, PoolMax: 5, PoolWaitSeconds: 0.5}
	if got != want {
		t.Errorf("parsePlayerMetrics = %+v, want %+v", got, want)
	}
	if _, err := parsePlayerMetrics(strings.NewReader(strings.Replace(body, `pool="player"`, `pool="settlement"`, 1))); err == nil {
		t.Error("a /metrics without the pool of player-service was taken")
	}
	if _, err := parsePlayerMetrics(strings.NewReader(withoutIn(body, "go_memstats_heap_idle_bytes"))); err == nil {
		t.Error("a /metrics without the free heap of player-service was taken")
	}
}
