package realtimetest

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// CounterValue sums the series of the collector's counters that carry the
// labels.
func CounterValue(t *testing.T, collector prometheus.Collector, labels map[string]string) float64 {
	t.Helper()
	metrics := make(chan prometheus.Metric, 64)
	go func() {
		collector.Collect(metrics)
		close(metrics)
	}()
	var total float64
	for metric := range metrics {
		var m dto.Metric
		if err := metric.Write(&m); err != nil {
			t.Fatal(err)
		}
		if hasLabels(m.GetLabel(), labels) {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

func hasLabels(pairs []*dto.LabelPair, want map[string]string) bool {
	for name, value := range want {
		found := false
		for _, pair := range pairs {
			if pair.GetName() == name && pair.GetValue() == value {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
