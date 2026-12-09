package main

import (
	"math"
	"testing"
	"time"
)

// series returns count points, one every step from the start of a run, with
// the value the function gives for each moment.
func series(count int, step time.Duration, value func(at time.Duration) float64) []point {
	points := make([]point, 0, count)
	for i := range count {
		at := time.Duration(i) * step
		points = append(points, point{at: at, value: value(at)})
	}
	return points
}

func flat(level float64) func(time.Duration) float64 {
	return func(time.Duration) float64 { return level }
}

func growing(start, perMinute float64) func(time.Duration) float64 {
	return func(at time.Duration) float64 { return start + perMinute*at.Minutes() }
}

// endPointSlope is the estimate Theil-Sen replaces: the line through the
// first and the last point. The tests use it to show what one bad point does
// to it.
func endPointSlope(points []point) float64 {
	first, last := points[0], points[len(points)-1]
	return (last.value - first.value) / (last.at - first.at).Minutes()
}

func near(got, want float64) bool {
	return math.Abs(got-want) < 1e-9
}

func TestTheilSen(t *testing.T) {
	tests := []struct {
		name   string
		points []point
		want   float64
		wantOK bool
	}{
		{
			name:   "flat series",
			points: series(41, 5*time.Second, flat(120)),
			want:   0,
			wantOK: true,
		},
		{
			name:   "steady growth",
			points: series(41, 5*time.Second, growing(120, 2)),
			want:   2,
			wantOK: true,
		},
		{
			name:   "steady decline",
			points: series(41, 5*time.Second, growing(120, -3)),
			want:   -3,
			wantOK: true,
		},
		{
			name:   "two points",
			points: []point{{at: 0, value: 10}, {at: 30 * time.Second, value: 11}},
			want:   2,
			wantOK: true,
		},
		{
			name: "even number of slopes takes the middle of the two central ones",
			// Slopes per minute between the pairs: 0, 0, 0 and 2, 3, 6.
			points: []point{
				{at: 0, value: 0},
				{at: time.Minute, value: 0},
				{at: 2 * time.Minute, value: 0},
				{at: 3 * time.Minute, value: 6},
			},
			want:   1,
			wantOK: true,
		},
		{
			name:   "one point has no slope",
			points: []point{{at: time.Minute, value: 10}},
			wantOK: false,
		},
		{
			name:   "no points have no slope",
			points: nil,
			wantOK: false,
		},
		{
			name:   "points at one moment have no slope",
			points: []point{{at: time.Minute, value: 10}, {at: time.Minute, value: 20}},
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := theilSen(tt.points)
			if ok != tt.wantOK {
				t.Fatalf("theilSen ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !near(got, tt.want) {
				t.Errorf("theilSen = %v per minute, want %v", got, tt.want)
			}
		})
	}
}

// PRA-STAB-SLOPE: one brief dip must not change the estimate. The same dip
// moves the line through the end points by tens of MiB per minute, which is
// why that line is not used.
func TestTheilSenIgnoresOneBriefDip(t *testing.T) {
	const samples = 41 // the last two thirds of a five-minute run
	shapes := []struct {
		name  string
		value func(time.Duration) float64
		want  float64
	}{
		{name: "flat", value: flat(120), want: 0},
		{name: "growing", value: growing(120, 2), want: 2},
	}
	bumps := []struct {
		name  string
		index int
		by    float64
	}{
		{name: "dip at the first sample", index: 0, by: -100},
		{name: "dip in the middle", index: samples / 2, by: -100},
		{name: "dip at the last sample", index: samples - 1, by: -100},
		{name: "spike at the last sample", index: samples - 1, by: 100},
	}

	for _, shape := range shapes {
		for _, bump := range bumps {
			t.Run(shape.name+" with a "+bump.name, func(t *testing.T) {
				points := series(samples, 5*time.Second, shape.value)
				points[bump.index].value += bump.by

				got, ok := theilSen(points)
				if !ok {
					t.Fatal("theilSen found no slope")
				}
				// The median moves by less than a tenth of the budget of
				// 1 MiB per minute.
				if math.Abs(got-shape.want) > 0.1 {
					t.Errorf("theilSen = %v per minute with the bump, want about %v as without it", got, shape.want)
				}

				atAnEnd := bump.index == 0 || bump.index == samples-1
				if naive := endPointSlope(points); atAnEnd && math.Abs(naive-shape.want) < 10 {
					t.Errorf("end point slope = %v per minute: the bump was meant to move it far from %v", naive, shape.want)
				}
			})
		}
	}
}

func TestLastTwoThirds(t *testing.T) {
	const run = 5 * time.Minute
	every5s := series(61, 5*time.Second, flat(0)) // 0 s, 5 s, ... 300 s

	tests := []struct {
		name      string
		points    []point
		wantCount int
		wantFirst time.Duration
	}{
		{
			name:      "a sample every 5 s of 5 minutes",
			points:    every5s,
			wantCount: 41,
			wantFirst: 100 * time.Second,
		},
		{
			name:      "the sample at the end of the first third is kept",
			points:    []point{{at: 99 * time.Second}, {at: 100 * time.Second}, {at: 101 * time.Second}},
			wantCount: 2,
			wantFirst: 100 * time.Second,
		},
		{
			name:      "samples of the first third only",
			points:    []point{{at: 0}, {at: 50 * time.Second}},
			wantCount: 0,
		},
		{
			name:      "no samples",
			points:    nil,
			wantCount: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := lastTwoThirds(tt.points, run)
			if len(got) != tt.wantCount {
				t.Fatalf("lastTwoThirds kept %d points, want %d", len(got), tt.wantCount)
			}
			if len(got) > 0 && got[0].at != tt.wantFirst {
				t.Errorf("first kept point is at %s, want %s", got[0].at, tt.wantFirst)
			}
		})
	}
}
