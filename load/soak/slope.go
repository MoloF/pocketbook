package main

import (
	"fmt"
	"sort"
	"time"
)

// point is one observation of a series: a value at a moment of the run.
type point struct {
	at    time.Duration
	value float64
}

// lastTwoThirds returns the points observed after the first third of a run of
// the given length. The first third is left to the warm-up: a process that
// has just started still allocates what it will then keep.
func lastTwoThirds(points []point, run time.Duration) []point {
	var kept []point
	for _, p := range points {
		if p.at >= run/3 {
			kept = append(kept, p)
		}
	}
	return kept
}

// goroutineWindow is the length of the windows whose minimum makes the
// series of the goroutines of a process.
const goroutineWindow = 30 * time.Second

// goroutineSlope returns the growth of the goroutines of a process per
// minute, as the owner decided after the soaks of T-0015: the minimum of the
// samples of every 30 s of the last two thirds of the run, then the
// Theil-Sen slope of those minima. A request in flight holds goroutines for
// the moment it is served and lifts a sample, never the minimum of 30 s; a
// goroutine left behind lifts every minimum after it, and the slope with
// them. The windows start where the judged part does and are whole windows
// of 30 s within the run, as the owner chose: a shorter one at the end holds
// fewer samples, and so a higher minimum, which lifted the slope of a soak
// of CI to 1.043 with no growth; a sample after the load, its clients gone,
// is no minimum either. The peaks of the goroutines stay judged on the
// samples themselves.
//
// Fewer than three minima tell no slope, and the error says so, as the
// memory does: a window without a sample has no minimum, so a run whose
// samples stopped would otherwise pass with a slope of 0. A run too short
// to hold three windows, the smoke of 30 s, has no slope and no error: no
// budget of such a profile judges the goroutines.
func goroutineSlope(points []point, run time.Duration) (float64, error) {
	minima := goroutineMinima(points, run)
	if len(minima) < minGoroutineMinima {
		if goroutineWindows(run) < minGoroutineMinima {
			return 0, nil
		}
		return 0, fmt.Errorf("%d minima of the goroutines in a run of %s: too few in its last two thirds to tell a slope", len(minima), run)
	}
	slope, _ := theilSen(minima)
	return slope, nil
}

// minGoroutineMinima is the fewest minima of the goroutines a slope is told
// from.
const minGoroutineMinima = 3

// goroutineWindows is the count of whole windows of goroutineWindow in the
// last two thirds of a run of the length given.
func goroutineWindows(run time.Duration) int {
	return int((run - run/3) / goroutineWindow)
}

// goroutineMinima are the minima goroutineSlope takes the slope of: one for
// every whole 30 s from the end of the first third to the end of the run, at
// the middle of its window.
func goroutineMinima(points []point, run time.Duration) []point {
	var minima []point
	for from := run / 3; from+goroutineWindow <= run; from += goroutineWindow {
		to := from + goroutineWindow
		lowest, found := 0.0, false
		for _, p := range points {
			if p.at >= from && p.at < to && (!found || p.value < lowest) {
				lowest, found = p.value, true
			}
		}
		if found {
			minima = append(minima, point{at: from + (to-from)/2, value: lowest})
		}
	}
	return minima
}

// theilSen returns the growth of a series per minute: the median of the
// slopes between all pairs of its points (the Theil-Sen estimator).
//
// The median is what makes the verdict repeatable. One brief dip or spike
// changes only the slopes of the pairs it takes part in, a minority, and the
// median ignores them. A line through the two end points, or a least-squares
// line, is pulled by that single point far enough to change the verdict
// between two runs of the same build.
//
// ok is false when no two points are apart in time, so there is no slope.
func theilSen(points []point) (perMinute float64, ok bool) {
	var slopes []float64
	for i := range points {
		for j := i + 1; j < len(points); j++ {
			elapsed := points[j].at - points[i].at
			if elapsed == 0 {
				continue
			}
			slopes = append(slopes, (points[j].value-points[i].value)/elapsed.Minutes())
		}
	}
	if len(slopes) == 0 {
		return 0, false
	}

	sort.Float64s(slopes)
	middle := len(slopes) / 2
	if len(slopes)%2 == 1 {
		return slopes[middle], true
	}
	return (slopes[middle-1] + slopes[middle]) / 2, true
}
