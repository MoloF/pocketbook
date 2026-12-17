package measure

import (
	"testing"
	"time"
)

func TestPercentiles(t *testing.T) {
	ms := func(values ...int) []time.Duration {
		durations := make([]time.Duration, len(values))
		for i, value := range values {
			durations[i] = time.Duration(value) * time.Millisecond
		}
		return durations
	}
	// 1 ms to 100 ms, one of each, in no order.
	var hundred []time.Duration
	for i := range 100 {
		hundred = append(hundred, time.Duration((i*37)%100+1)*time.Millisecond)
	}

	tests := []struct {
		name      string
		durations []time.Duration
		want      Latency
	}{
		{name: "none", durations: nil, want: Latency{}},
		{name: "one", durations: ms(7), want: Latency{P50: 7, P95: 7, P99: 7, Worst: 7}},
		{name: "two", durations: ms(9, 1), want: Latency{P50: 1, P95: 9, P99: 9, Worst: 9}},
		{name: "a hundred", durations: hundred, want: Latency{P50: 50, P95: 95, P99: 99, Worst: 100}},
		{name: "one slow among many", durations: append(ms(500), make([]time.Duration, 999)...), want: Latency{Worst: 500}},
		{name: "parts of a millisecond", durations: []time.Duration{1500 * time.Microsecond}, want: Latency{P50: 1.5, P95: 1.5, P99: 1.5, Worst: 1.5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := append([]time.Duration(nil), tt.durations...)
			if got := Percentiles(tt.durations); got != tt.want {
				t.Errorf("percentiles = %+v, want %+v", got, tt.want)
			}
			for i := range before {
				if tt.durations[i] != before[i] {
					t.Fatal("percentiles changed the order of the durations it was given")
				}
			}
		})
	}
}
