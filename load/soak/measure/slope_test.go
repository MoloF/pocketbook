package measure

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

// series returns count points, one every step from the start of a run, with
// the value the function gives for each moment.
func series(count int, step time.Duration, value func(at time.Duration) float64) []Point {
	points := make([]Point, 0, count)
	for i := range count {
		at := time.Duration(i) * step
		points = append(points, Point{At: at, Value: value(at)})
	}
	return points
}

// samplesOf is a series of a five-minute run sampled every 5 s, the index of
// each sample beside its moment.
func samplesOf(value func(at time.Duration, i int) float64) []Point {
	var points []Point
	for i, at := 0, time.Duration(0); at < 5*time.Minute; i, at = i+1, at+5*time.Second {
		points = append(points, Point{At: at, Value: value(at, i)})
	}
	return points
}

func flat(level float64) func(time.Duration) float64 {
	return func(time.Duration) float64 { return level }
}

func growing(start, perMinute float64) func(time.Duration) float64 {
	return func(at time.Duration) float64 { return start + perMinute*at.Minutes() }
}

func near(got, want float64) bool {
	return math.Abs(got-want) < 1e-9
}

// endPointSlope is the estimate Theil-Sen replaces: the line through the
// first and the last point. The tests use it to show what one bad point does
// to it.
func endPointSlope(points []Point) float64 {
	first, last := points[0], points[len(points)-1]
	return (last.Value - first.Value) / (last.At - first.At).Minutes()
}

func TestTheilSen(t *testing.T) {
	tests := []struct {
		name   string
		points []Point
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
			points: []Point{{At: 0, Value: 10}, {At: 30 * time.Second, Value: 11}},
			want:   2,
			wantOK: true,
		},
		{
			name: "even number of slopes takes the middle of the two central ones",
			// Slopes per minute between the pairs: 0, 0, 0 and 2, 3, 6.
			points: []Point{
				{At: 0, Value: 0},
				{At: time.Minute, Value: 0},
				{At: 2 * time.Minute, Value: 0},
				{At: 3 * time.Minute, Value: 6},
			},
			want:   1,
			wantOK: true,
		},
		{
			name:   "one point has no slope",
			points: []Point{{At: time.Minute, Value: 10}},
			wantOK: false,
		},
		{
			name:   "no points have no slope",
			points: nil,
			wantOK: false,
		},
		{
			name:   "points at one moment have no slope",
			points: []Point{{At: time.Minute, Value: 10}, {At: time.Minute, Value: 20}},
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := TheilSen(tt.points)
			if ok != tt.wantOK {
				t.Fatalf("theilSen ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && !near(got, tt.want) {
				t.Errorf("theilSen = %v per minute, want %v", got, tt.want)
			}
		})
	}
}

// One brief dip must not change the estimate. The same dip moves the line
// through the end points by tens of MiB per minute, which is why that line
// is not used.
func TestTheilSen_oneBriefDip(t *testing.T) {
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
				points[bump.index].Value += bump.by

				got, ok := TheilSen(points)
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
		points    []Point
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
			points:    []Point{{At: 99 * time.Second}, {At: 100 * time.Second}, {At: 101 * time.Second}},
			wantCount: 2,
			wantFirst: 100 * time.Second,
		},
		{
			name:      "samples of the first third only",
			points:    []Point{{At: 0}, {At: 50 * time.Second}},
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
			got := LastTwoThirds(tt.points, run)
			if len(got) != tt.wantCount {
				t.Fatalf("lastTwoThirds kept %d points, want %d", len(got), tt.wantCount)
			}
			if len(got) > 0 && got[0].At != tt.wantFirst {
				t.Errorf("first kept point is at %s, want %s", got[0].At, tt.wantFirst)
			}
		})
	}
}

// stepAt is a count of 80 goroutines that rises by the given number at the
// given moment of the run and stays there.
func stepAt(from time.Duration, by float64) func(time.Duration, int) float64 {
	return func(at time.Duration, _ int) float64 {
		if at >= from {
			return 80 + by
		}
		return 80
	}
}

// noise returns a deterministic noise of up to spread either way: every call
// takes the next number of a linear congruential sequence.
func noise(spread int) func() float64 {
	state := uint64(12345)
	return func() float64 {
		state = (1103515245*state + 12345) % (1 << 31)
		return float64(int(state%uint64(2*spread+1)) - spread)
	}
}

// ciRealtimeGoroutines are the goroutines of realtime-service in a soak of CI
// with no growth, a sample every 5 s from 80 s to 300 s. Their minima of
// every 30 s of the last two thirds, 269, 267, 269, 269, 270 and 271, had the
// slope 1.33 a minute: the connections came and went, two goroutines each.
var ciRealtimeGoroutines = []float64{
	273, 269, 281, 271, 272, 274, 274, 269, 273, 269, 275, 273, 278, 271, 275,
	267, 271, 273, 272, 271, 275, 269, 275, 269, 271, 274, 276, 269, 270, 276,
	273, 272, 271, 273, 273, 273, 271, 272, 276, 271, 275, 271, 276, 275, 273,
}

// ciBFFGoroutines are the goroutines of BFF less its requests in flight in
// the soak of CI with the steepest floor of 39, a sample every 5 s from 80 s
// to 300 s: 79 from 90 to 110 s, 84 and more from 270 s on.
var ciBFFGoroutines = []float64{
	83, 83, 79, 79, 79, 80, 79, 84, 82, 82, 82, 83, 82, 81, 85,
	82, 84, 83, 84, 85, 83, 81, 83, 81, 82, 82, 81, 81, 84, 85,
	83, 84, 86, 82, 81, 83, 84, 82, 84, 84, 84, 84, 87, 87, 85,
}

// ciSeries replays samples of a soak of CI taken every 5 s from 80 s on: a
// moment before the first gets the first, one after the last the last.
func ciSeries(values []float64) func(time.Duration, int) float64 {
	return func(at time.Duration, _ int) float64 {
		i := max(0, int((at-80*time.Second)/(5*time.Second)))
		return values[min(i, len(values)-1)]
	}
}

// A sample is lowered to the lowest of the last three samples, itself and
// the two before it: those of the first third count, the samples of the
// first third have no floor of their own, and the sample three steps back
// stays out even when it was taken a few milliseconds late.
func TestGoroutineFloor(t *testing.T) {
	run := 5 * time.Minute
	want := []float64{70, 86, 86, 86, 92}
	for _, late := range []time.Duration{0, 3 * time.Millisecond} {
		t.Run(fmt.Sprint("sample at 105 s late by ", late), func(t *testing.T) {
			points := []Point{
				{At: 90 * time.Second, Value: 70},
				{At: 95 * time.Second, Value: 88},
				{At: 100 * time.Second, Value: 90},
				{At: 105*time.Second + late, Value: 86},
				{At: 110 * time.Second, Value: 92},
				{At: 115 * time.Second, Value: 95},
				{At: 120 * time.Second, Value: 94},
			}
			var got []float64
			for _, p := range GoroutineFloor(points, run) {
				got = append(got, p.Value)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("the floor is %v, want %v", got, want)
			}
		})
	}
}

// The owner's measure of the goroutines: a flat count that requests in
// flight lift in two samples of three, more of them late in the run, has no
// slope by its floor, while the samples themselves climb above the budget of
// 1 a minute.
func TestGoroutineSlope_requestsInFlight(t *testing.T) {
	run := 5 * time.Minute
	flat := samplesOf(func(at time.Duration, i int) float64 {
		if i%3 == 0 {
			return 85
		}
		return 85 + 1 + float64(int(10*at/run))
	})
	if raw, _ := TheilSen(LastTwoThirds(flat, run)); raw <= 1 {
		t.Fatalf("the samples climb %.2f a minute, want above 1 for the test to mean something", raw)
	}
	if got, _, err := goroutineSlope(flat, run); err != nil || got != 0 {
		t.Fatalf("a flat count lifted by requests in flight has the slope %.2f, %v; want 0", got, err)
	}
}

// A count that does not grow stays within the budget of 1 a minute when a
// connection kept open lifts its floor by two from late in the run to its
// end, from the last 20 s to its second half, and in two soaks of CI: that
// of realtime-service whose minima of every 30 s read as growth, and that of
// BFF with the steepest floor.
func TestGoroutineSlope_noGrowth(t *testing.T) {
	run := 5 * time.Minute
	tests := []struct {
		name  string
		value func(time.Duration, int) float64
	}{
		{name: "two more over the last 20 s", value: stepAt(280*time.Second, 2)},
		{name: "two more over the last 60 s", value: stepAt(240*time.Second, 2)},
		{name: "two more over the last 90 s", value: stepAt(210*time.Second, 2)},
		{name: "two more over the second half", value: stepAt(200*time.Second, 2)},
		{name: "realtime-service in a soak of CI", value: ciSeries(ciRealtimeGoroutines)},
		{name: "BFF in a soak of CI", value: ciSeries(ciBFFGoroutines)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, _, err := goroutineSlope(samplesOf(tt.value), run); err != nil || got > 1 {
				t.Fatalf("the slope is %.2f, %v; want 1 a minute at the most", got, err)
			}
		})
	}
}

// A real leak still fails under a noise of two goroutines either way: a
// goroutine and a quarter a minute, just above the budget; two a minute; and
// one goroutine left for every 50 requests of a soak, about 205 a minute.
func TestGoroutineSlope_leak(t *testing.T) {
	run := 5 * time.Minute
	for _, perMinute := range []float64{1.25, 2, 205} {
		t.Run(fmt.Sprint(perMinute), func(t *testing.T) {
			noisy := noise(2)
			leak := samplesOf(func(at time.Duration, _ int) float64 {
				return 85 + perMinute*at.Minutes() + noisy()
			})
			if got, _, err := goroutineSlope(leak, run); err != nil || got <= 1 {
				t.Fatalf("a leak of %v goroutines a minute has the slope %.2f, %v; want above the budget of 1", perMinute, got, err)
			}
		})
	}
}

// The floor ends with the run: a sample after the load, its clients gone,
// is none of it.
func TestGoroutineFloor_stopsWithTheRun(t *testing.T) {
	run := 5 * time.Minute
	leak := samplesOf(func(at time.Duration, _ int) float64 { return 85 + 2*at.Minutes() })
	leak = append(leak, Point{At: run + 7*time.Second, Value: 30})
	floor := GoroutineFloor(leak, run)
	if len(floor) != 40 || slices.ContainsFunc(floor, func(p Point) bool { return p.At >= run }) {
		t.Fatalf("the floor is %v: want the 40 samples from 100 s to 295 s", floor)
	}
	if got, _, err := goroutineSlope(leak, run); err != nil || got < 1.9 || got > 2.1 {
		t.Fatalf("a leak of 2 a minute has the slope %.2f, %v; want 2", got, err)
	}
}

// A run whose samples stopped fails, as one with too few samples of the
// memory does: a stretch of 30 s without a sample in the last two thirds
// would otherwise leave a slope of 0.
func TestGoroutineSlope_stoppedSamples(t *testing.T) {
	run := 5 * time.Minute
	tests := []struct {
		name    string
		missing func(Point) bool
		wantErr bool
	}{
		{name: "none after 2m30s", missing: func(p Point) bool { return p.At >= 150*time.Second }, wantErr: true},
		{name: "none from 160 s to 180 s", missing: func(p Point) bool { return p.At >= 160*time.Second && p.At <= 180*time.Second }, wantErr: true},
		{name: "none after 270 s", missing: func(p Point) bool { return p.At > 270*time.Second }, wantErr: true},
		{name: "none from 160 s to 175 s", missing: func(p Point) bool { return p.At >= 160*time.Second && p.At <= 175*time.Second }},
		{name: "none after 275 s", missing: func(p Point) bool { return p.At > 275*time.Second }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			samples := slices.DeleteFunc(samplesOf(func(time.Duration, int) float64 { return 85 }), tt.missing)
			got, _, err := goroutineSlope(samples, run)
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "samples stopped") {
					t.Fatalf("the slope is %.2f, %v; want an error of samples that stopped", got, err)
				}
				return
			}
			if err != nil || got != 0 {
				t.Fatalf("the slope is %.2f, %v; want 0 and no error", got, err)
			}
		})
	}
}

// The smoke of 30 s is too short to tell a slope of the goroutines: none,
// no floor for the report and no error, even with samples that climb.
func TestGoroutineSlope_smoke(t *testing.T) {
	smoke := 30 * time.Second
	climbing := samplesOf(func(at time.Duration, _ int) float64 { return 85 + 205*at.Minutes() })
	if got, floor, err := goroutineSlope(climbing, smoke); err != nil || got != 0 || floor != nil {
		t.Fatalf("the smoke has the slope %.2f and the floor %v, %v; want none and no error", got, floor, err)
	}
}
