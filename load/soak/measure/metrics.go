package measure

import (
	"fmt"
	"io"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// watchdogStallsMetric is the counter a watchdog of package obs keeps, in
// the service and in the harness alike.
const watchdogStallsMetric = "watchdog_stalls_total"

// deadLettersMetric is the counter every consumer keeps of the messages it
// sent to a dead-letter topic, with its consumer group in the label group.
// A series comes with the first such message: none is none sent.
const deadLettersMetric = "dlq_messages_total"

func metricFamilies(body io.Reader) (map[string]*dto.MetricFamily, error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(body)
	if err != nil {
		return nil, fmt.Errorf("parse /metrics: %w", err)
	}
	return families, nil
}

func gauge(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
		return 0, fmt.Errorf("/metrics has no gauge %s", name)
	}
	return family.GetMetric()[0].GetGauge().GetValue(), nil
}

// counter returns the value of a counter without labels; one that is gone
// is an error, as a gone gauge is: its budget would pass on nothing.
func counter(families map[string]*dto.MetricFamily, name string) (float64, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetCounter() == nil {
		return 0, fmt.Errorf("/metrics has no counter %s", name)
	}
	return family.GetMetric()[0].GetCounter().GetValue(), nil
}

// labeledGauge returns the value of the one series of a gauge whose label
// has the given value.
func labeledGauge(families map[string]*dto.MetricFamily, name, label, value string) (float64, error) {
	for _, metric := range families[name].GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && metric.GetGauge() != nil {
				return metric.GetGauge().GetValue(), nil
			}
		}
	}
	return 0, fmt.Errorf("/metrics has no gauge %s{%s=%q}", name, label, value)
}

// labeledCounter returns the value of the one series of a counter whose
// label has the given value.
func labeledCounter(families map[string]*dto.MetricFamily, name, label, value string) (float64, error) {
	for _, metric := range families[name].GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label && pair.GetValue() == value && metric.GetCounter() != nil {
				return metric.GetCounter().GetValue(), nil
			}
		}
	}
	return 0, fmt.Errorf("/metrics has no counter %s{%s=%q}", name, label, value)
}

// sum adds up the series of a gauge or of a counter; a metric that has none
// adds up to zero.
func sum(family *dto.MetricFamily) float64 {
	total := 0.0
	for _, metric := range family.GetMetric() {
		total += metric.GetGauge().GetValue() + metric.GetCounter().GetValue()
	}
	return total
}

// byGroup adds up the series of a family by their label group, each series
// read by value: the partitions of one consumer group together.
func byGroup(family *dto.MetricFamily, value func(*dto.Metric) float64) map[string]float64 {
	return byLabel(family, "group", value)
}

// byLabel adds up the series of a family by the value of their label, each
// series read by value.
func byLabel(family *dto.MetricFamily, label string, value func(*dto.Metric) float64) map[string]float64 {
	sums := map[string]float64{}
	for _, metric := range family.GetMetric() {
		for _, pair := range metric.GetLabel() {
			if pair.GetName() == label {
				sums[pair.GetValue()] += value(metric)
			}
		}
	}
	return sums
}

func gaugeValue(metric *dto.Metric) float64 { return metric.GetGauge().GetValue() }

func counterValue(metric *dto.Metric) float64 { return metric.GetCounter().GetValue() }
