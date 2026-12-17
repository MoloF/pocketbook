package measure

import (
	"math"
	"slices"
	"strings"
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

// samplesOf is a series of a five-minute run sampled every 5 s, the index of
// each sample beside its moment.
func samplesOf(value func(at time.Duration, i int) float64) []point {
	var points []point
	for i, at := 0, time.Duration(0); at < 5*time.Minute; i, at = i+1, at+5*time.Second {
		points = append(points, point{at: at, value: value(at, i)})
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
func endPointSlope(points []point) float64 {
	first, last := points[0], points[len(points)-1]
	return (last.value - first.value) / (last.at - first.at).Minutes()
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

// The owner's measure of the goroutines: a flat count that requests in
// flight lift in two samples of three, more of them late in the run, has no
// slope by the minimum of every 30 s, while the samples themselves climb
// above the budget of 1 a minute.
func TestGoroutineSlope_requestsInFlight(t *testing.T) {
	run := 5 * time.Minute
	flat := samplesOf(func(at time.Duration, i int) float64 {
		if i%3 == 0 {
			return 85
		}
		return 85 + 1 + float64(int(10*at/run))
	})
	if raw, _ := theilSen(lastTwoThirds(flat, run)); raw <= 1 {
		t.Fatalf("the samples climb %.2f a minute, want above 1 for the test to mean something", raw)
	}
	if got, err := goroutineSlope(flat, run); err != nil || got > 1 {
		t.Fatalf("a flat count lifted by requests in flight has the slope %.2f a minute, want 1 at the most", got)
	}
}

// A real leak still fails: two goroutines a minute under a noise of three
// either way lift the minimum of every 30 s by two a minute.
func TestGoroutineSlope_leak(t *testing.T) {
	run := 5 * time.Minute
	noise := uint64(12345)
	leak := samplesOf(func(at time.Duration, _ int) float64 {
		noise = (1103515245*noise + 12345) % (1 << 31)
		return 85 + 2*at.Minutes() + float64(noise%7) - 3
	})
	if got, err := goroutineSlope(leak, run); err != nil || got <= 1 {
		t.Fatalf("a leak of 2 goroutines a minute has the slope %.2f, want above the budget of 1", got)
	}
}

// The minima are one for every whole 30 s from the end of the first third to
// the end of the run: a sample after the load, its clients gone, is no
// minimum of the run.
func TestGoroutineMinima_stopWithTheRun(t *testing.T) {
	run := 5 * time.Minute
	leak := samplesOf(func(at time.Duration, _ int) float64 { return 85 + 2*at.Minutes() })
	leak = append(leak, point{at: run + 7*time.Second, value: 30})
	minima := goroutineMinima(leak, run)
	if len(minima) != 6 {
		t.Fatalf("%d minima in the last two thirds of a run of five minutes, want 6: %v", len(minima), minima)
	}
	for _, m := range minima {
		if m.value < 85 || m.at >= run {
			t.Fatalf("the minima are %v: a sample after the run is one of them", minima)
		}
	}
	if got, err := goroutineSlope(leak, run); err != nil || got < 1.9 || got > 2.1 {
		t.Fatalf("a leak of 2 a minute has the slope %.2f, want 2", got)
	}
}

// The owner's choice after a soak of CI: whole windows of 30 s only. In a run
// of five minutes the judged part starts at 100 s, and the last 20 s are no
// window: with fewer samples their minimum is higher, and as a window of its
// own it lifted a flat count to a slope of 1.043. A flat count whose last
// 20 s sit higher has no slope.
func TestGoroutineMinima_shortLastWindow(t *testing.T) {
	run := 5 * time.Minute
	flat := samplesOf(func(at time.Duration, _ int) float64 {
		if at >= 280*time.Second {
			return 90
		}
		return 85
	})
	for _, m := range goroutineMinima(flat, run) {
		if m.at > 280*time.Second-goroutineWindow/2 {
			t.Fatalf("the minima are %v: the last 20 s of the run are a window of their own", goroutineMinima(flat, run))
		}
	}
	if got, err := goroutineSlope(flat, run); err != nil || got != 0 {
		t.Fatalf("a flat count whose last 20 s sit higher has the slope %.2f, want 0", got)
	}
}

// Fewer than three minima tell no slope, as too few samples of the memory
// tell none, and the run fails: samples that stop halfway through a soak
// leave windows without a minimum, which would otherwise pass with a slope
// of 0. The smoke of 30 s holds no whole window in its last two thirds and
// has no slope and no error; three minima are enough.
func TestGoroutineSlope_tooFewMinima(t *testing.T) {
	run := 5 * time.Minute
	stopped := samplesOf(func(time.Duration, int) float64 { return 85 })
	stopped = slices.DeleteFunc(stopped, func(p point) bool { return p.at >= 150*time.Second })
	if minima := goroutineMinima(stopped, run); len(minima) != 2 {
		t.Fatalf("%d minima of samples that stop at 2m30s, want 2 for the test to mean something", len(minima))
	}
	if _, err := goroutineSlope(stopped, run); err == nil || !strings.Contains(err.Error(), "too few") {
		t.Fatalf("the slope of two minima: %v, want an error of too few minima", err)
	}

	three := slices.DeleteFunc(samplesOf(func(time.Duration, int) float64 { return 85 }), func(p point) bool { return p.at >= 190*time.Second })
	if got, err := goroutineSlope(three, run); err != nil || got != 0 {
		t.Fatalf("the slope of three flat minima: %.2f, %v; want 0 and no error", got, err)
	}

	smoke := 30 * time.Second
	if got, err := goroutineSlope(samplesOf(func(time.Duration, int) float64 { return 85 }), smoke); err != nil || got != 0 {
		t.Fatalf("the slope of the smoke: %.2f, %v; want none and no error", got, err)
	}
}
