package measure

import (
	"reflect"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// A run that did not reach a rule of the settlement fails, whatever its
// budgets say.
func TestSettlementMeasured_failures(t *testing.T) {
	reached := SettlementMeasured{Resettled: 3, VoidedBefore: 1, VoidedAfter: 1, ManualBefore: 1, ManualAfter: 1}
	if got := reached.Failures(); len(got) != 0 {
		t.Errorf("failures = %v, want none", got)
	}
	for _, tt := range []struct {
		name   string
		change func(*SettlementMeasured)
		want   string
	}{
		{name: "no resettlement", change: func(m *SettlementMeasured) { m.Resettled = 0 }, want: "no bet was settled again"},
		{name: "no void before a settlement", change: func(m *SettlementMeasured) { m.VoidedBefore = 0 }, want: "no bet was voided before its settlement"},
		{name: "no void after a settlement", change: func(m *SettlementMeasured) { m.VoidedAfter = 0 }, want: "no bet was voided after its settlement"},
		{name: "no settlement by hand before a result", change: func(m *SettlementMeasured) { m.ManualBefore = 0 }, want: "no bet was settled by hand before its result"},
		{name: "no settlement by hand after a result", change: func(m *SettlementMeasured) { m.ManualAfter = 0 }, want: "no bet was settled by hand after its result"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := reached
			tt.change(&m)
			got := m.Failures()
			if len(got) != 1 || !strings.Contains(got[0], tt.want) {
				t.Errorf("failures = %v, want one with %q", got, tt.want)
			}
		})
	}
}

// settlementMetricsText is a /metrics of settlement-service that is well.
const settlementMetricsText = soaktest.ProcessMetricsText + `# TYPE outbox_oldest_age_seconds gauge
outbox_oldest_age_seconds 0.3
# TYPE db_pool_acquired_connections gauge
db_pool_acquired_connections{pool="settlement"} 2
# TYPE db_pool_max_connections gauge
db_pool_max_connections{pool="settlement"} 10
# TYPE kafka_consumer_lag gauge
kafka_consumer_lag{group="settlement-results",partition="0",topic="feed.results"} 1
kafka_consumer_lag{group="settlement-results",partition="1",topic="feed.results"} 2
kafka_consumer_lag{group="settlement-bets",partition="0",topic="bet.events"} 5
# TYPE dlq_messages_total counter
dlq_messages_total{group="settlement-bets",topic="bet.events"} 1
# TYPE watchdog_stalls_total counter
watchdog_stalls_total{loop="settlement-batch"} 2
`

func TestParseSettlementMetrics(t *testing.T) {
	got, err := parseSettlementMetrics(strings.NewReader(settlementMetricsText))
	if err != nil {
		t.Fatal(err)
	}
	want := SettlementScraped{
		RSSBytes: 28 * MiB, HeapInuseBytes: 8 * MiB, RuntimeReserveBytes: 3.5 * MiB, Goroutines: 61, WatchdogStalls: 2, OutboxAge: 0.3,
		ConsumerLag:  map[string]float64{SettlementResultsGroup: 3, SettlementBetsGroup: 5},
		DeadLetters:  map[string]float64{SettlementBetsGroup: 1},
		PoolAcquired: 2, PoolMax: 10,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseSettlementMetrics = %+v, want %+v", got, want)
	}
	// A gauge that is gone would pass its budget.
	for _, missing := range []string{"outbox_oldest_age_seconds 0.3", `db_pool_max_connections{pool="settlement"} 10`, "go_memstats_stack_inuse_bytes 1.572864e+06"} {
		if _, err := parseSettlementMetrics(strings.NewReader(strings.Replace(settlementMetricsText, missing, "", 1))); err == nil {
			t.Errorf("without %q: no error", missing)
		}
	}
}
