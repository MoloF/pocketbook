package measure

import (
	"slices"
	"time"
)

// Latency is how long a kind of call took over a run, in milliseconds.
type Latency struct {
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Worst float64 `json:"worst"`
}

// Percentiles returns the median, the 95th and the 99th percentile and the
// worst of the durations, in milliseconds. A percentile is the smallest
// duration that at least that share of the calls did not exceed.
func Percentiles(durations []time.Duration) Latency {
	if len(durations) == 0 {
		return Latency{}
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)

	at := func(percent int) float64 {
		return milliseconds(sorted[nearestRank(len(sorted), percent)-1])
	}
	return Latency{P50: at(50), P95: at(95), P99: at(99), Worst: milliseconds(sorted[len(sorted)-1])}
}

// nearestRank is a percentile's rank among n sorted values, rounded up and
// counted from 1.
func nearestRank(n, percent int) int {
	return (n*percent + 99) / 100
}

func milliseconds(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
