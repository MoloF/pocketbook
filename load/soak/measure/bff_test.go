package measure

import (
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

func TestParseBFFMetrics(t *testing.T) {
	const text = `# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 3.145728e+07
# TYPE go_memstats_heap_inuse_bytes gauge
go_memstats_heap_inuse_bytes 8.388608e+06
# TYPE go_goroutines gauge
go_goroutines 25
# TYPE bff_requests_in_flight gauge
bff_requests_in_flight 4
# TYPE bff_redis_pool_in_use_connections gauge
bff_redis_pool_in_use_connections 2
# TYPE bff_redis_pool_max_connections gauge
bff_redis_pool_max_connections 8
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="request"} 1
watchdog_stalls_total{loop="jwks-refresh"} 0
# TYPE bff_rate_limit_failures_total counter
bff_rate_limit_failures_total 3
# TYPE bff_redis_pool_timeouts_total counter
bff_redis_pool_timeouts_total 2
# TYPE bff_redis_pool_waits_total counter
bff_redis_pool_waits_total 40
# TYPE bff_redis_pool_wait_seconds_total counter
bff_redis_pool_wait_seconds_total 0.75
# TYPE bff_open_requests_overloaded_total counter
bff_open_requests_overloaded_total 118
# TYPE bff_keycloak_connection_wait_seconds histogram
bff_keycloak_connection_wait_seconds_bucket{le="0.01"} 900
bff_keycloak_connection_wait_seconds_bucket{le="0.75"} 990
bff_keycloak_connection_wait_seconds_bucket{le="+Inf"} 1000
bff_keycloak_connection_wait_seconds_sum 80
bff_keycloak_connection_wait_seconds_count 1000
` + soaktest.RuntimeReserveText
	got, err := parseBFFMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	want := BFFScraped{
		RSSBytes: 31457280, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 25, RequestsInFlight: 4, WatchdogStalls: 1, RedisInUse: 2, RedisMax: 8,
		RateLimitFailures: 3, PoolTimeouts: 2, RedisWaits: 40, RedisWaitSeconds: 0.75, OpenOverloaded: 118,
		KeycloakWaits: []HistogramBucket{{0.01, 900}, {0.75, 990}, {math.Inf(1), 1000}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseBFFMetrics = %+v, want %+v", got, want)
	}
	// A gauge, a counter or a histogram that is gone would pass its budget
	// or hide its row.
	for _, gone := range []string{
		"bff_redis_pool_max_connections 8", "bff_rate_limit_failures_total 3", "bff_redis_pool_timeouts_total 2",
		"bff_redis_pool_waits_total 40", "bff_redis_pool_wait_seconds_total 0.75",
		"bff_open_requests_overloaded_total 118", "# TYPE bff_keycloak_connection_wait_seconds histogram",
		"go_memstats_heap_idle_bytes 3.145728e+06",
	} {
		if _, err := parseBFFMetrics(strings.NewReader(strings.Replace(text, gone, "", 1))); err == nil {
			t.Errorf("parseBFFMetrics without %q = nil error, want one", gone)
		}
	}
}
