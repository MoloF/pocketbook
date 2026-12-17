package measure

import (
	"math"
	"testing"
)

// The p99 and the worst of the delay of the loop come from the buckets the
// run added between its first and its last sample: what the site did
// before the run does not count, and a scrape by Prometheus takes nothing.
func TestBoundsMs(t *testing.T) {
	bounds := []float64{0.01, 0.05, 1, 30, math.Inf(1)}
	histogram := func(counts ...float64) []HistogramBucket {
		buckets := make([]HistogramBucket, len(bounds))
		for i := range bounds {
			buckets[i] = HistogramBucket{bounds[i], counts[i]}
		}
		return buckets
	}
	// Before the run: a slow start of 5 delays past a second.
	before := histogram(10, 10, 10, 15, 15)
	tests := []struct {
		name         string
		last         []HistogramBucket
		p99, worstMs float64
	}{
		{"all within 10 ms", histogram(1010, 1010, 1010, 1015, 1015), 10, 10},
		{"one in a hundred up to 50 ms", histogram(1000, 1010, 1010, 1015, 1015), 10, 50},
		{"two in a hundred up to 50 ms", histogram(990, 1010, 1010, 1015, 1015), 50, 50},
		{"a stall of 6 s", histogram(1009, 1009, 1009, 1015, 1015), 10, 30000},
		{"a stall past 30 s", histogram(1009, 1009, 1009, 1014, 1015), 10, loopBeyondMs},
		{"no delay measured", before, 0, 0},
	}
	for _, tt := range tests {
		p99, worst := boundsMs(before, tt.last, loopBeyondMs)
		if p99 != tt.p99 || worst != tt.worstMs {
			t.Errorf("%s: p99 %v, worst %v; want %v and %v", tt.name, p99, worst, tt.p99, tt.worstMs)
		}
	}
}
