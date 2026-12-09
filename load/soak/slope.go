package main

import (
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
