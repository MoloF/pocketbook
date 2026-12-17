package measure

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	dto "github.com/prometheus/client_model/go"
)

// HistogramBucket is a bucket of a cumulative histogram: how many
// observations were at most UpperBound seconds.
type HistogramBucket struct {
	UpperBound float64 `json:"-"`
	Count      float64 `json:"count"`
}

// MarshalJSON writes the bound of +Inf as a string, which JSON can hold.
func (b HistogramBucket) MarshalJSON() ([]byte, error) {
	bound := strconv.FormatFloat(b.UpperBound, 'g', -1, 64)
	return json.Marshal(struct {
		Le    string  `json:"le"`
		Count float64 `json:"count"`
	}{bound, b.Count})
}

// histogramOf reads the one series of a histogram, its +Inf bucket last.
func histogramOf(families map[string]*dto.MetricFamily, name string) ([]HistogramBucket, error) {
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 || family.GetMetric()[0].GetHistogram() == nil {
		return nil, fmt.Errorf("/metrics has no histogram %s", name)
	}
	histogram := family.GetMetric()[0].GetHistogram()
	buckets := make([]HistogramBucket, 0, len(histogram.GetBucket())+1)
	for _, bucket := range histogram.GetBucket() {
		buckets = append(buckets, HistogramBucket{UpperBound: bucket.GetUpperBound(), Count: float64(bucket.GetCumulativeCount())})
	}
	if n := len(buckets); n == 0 || !math.IsInf(buckets[n-1].UpperBound, 1) {
		buckets = append(buckets, HistogramBucket{UpperBound: math.Inf(1), Count: float64(histogram.GetSampleCount())})
	}
	return buckets, nil
}

// boundsMs takes the p99 and the worst of what a histogram gained between
// two readings, in ms: each is the bound of the first bucket that holds
// that share, so at most that. Beyond the last finite bound reads beyondMs.
func boundsMs(first, last []HistogramBucket, beyondMs float64) (p99Ms, worstMs float64) {
	if len(first) != len(last) || len(last) == 0 {
		return 0, 0
	}
	total := last[len(last)-1].Count - first[len(first)-1].Count
	if total <= 0 {
		return 0, 0
	}
	boundMs := func(i int) float64 {
		if math.IsInf(last[i].UpperBound, 1) {
			return beyondMs
		}
		return last[i].UpperBound * 1000
	}
	p99Ms, worstMs = -1, -1
	for i := range last {
		held := last[i].Count - first[i].Count
		if p99Ms < 0 && held >= 0.99*total {
			p99Ms = boundMs(i)
		}
		if worstMs < 0 && held >= total {
			worstMs = boundMs(i)
		}
	}
	return p99Ms, worstMs
}
