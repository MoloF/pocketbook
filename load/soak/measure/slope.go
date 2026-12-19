package measure

import (
	"fmt"
	"sort"
	"time"
)

// Point is one observation of a series: a value at a moment of the run.
type Point struct {
	At    time.Duration
	Value float64
}

// LastTwoThirds returns the points observed after the first third of a run of
// the given length. The first third is left to the warm-up: a process that
// has just started still allocates what it will then keep.
func LastTwoThirds(points []Point, run time.Duration) []Point {
	var kept []Point
	for _, p := range points {
		if p.At >= run/3 {
			kept = append(kept, p)
		}
	}
	return kept
}

// goroutineFloorSpan is how far back the floor of a sample of the goroutines
// looks: two and a half steps, so that it holds the sample and the two
// before it. A sample is taken a few milliseconds after its tick, and a
// span of three whole steps would hold a fourth one, the one three steps
// back, whenever that one was taken later than the sample: the floor would
// then follow the scheduler.
const goroutineFloorSpan = SampleEvery * 5 / 2

// goroutineGap is a stretch of the last two thirds of a run without a
// sample of the goroutines: a stretch this long fails the run.
const goroutineGap = 30 * time.Second

// minGoroutineSpan is the shortest last two thirds of a run that tell a
// slope of the goroutines.
const minGoroutineSpan = 90 * time.Second

// goroutineSlope returns the growth of a process's goroutines per minute:
// the Theil-Sen slope of their floor (GoroutineFloor) over the run's last
// two thirds. A request in flight holds goroutines for the moment it is
// served and lifts a sample, never the floor. A connection held for a minute
// or so lifts the floor by its goroutines for that time only: the pairs of
// points across the step are too few to move the median much. A goroutine
// left behind lifts the floor from then on, and the slope with it. The
// floor comes back with the slope, for the report to show its ends; a run
// without a slope has none.
//
// A run whose samples stopped fails: a stretch of goroutineGap without a
// sample in the last two thirds is an error, as the memory's too few
// samples are, for the samples left would tell a slope of 0. A run whose
// last two thirds are shorter than minGoroutineSpan, the 30 s smoke, has no
// slope and no error: no budget of such a profile judges the goroutines,
// and over so short a part one step of two goroutines reads as growth.
func goroutineSlope(points []Point, run time.Duration) (slope float64, floor []Point, err error) {
	if run-run/3 < minGoroutineSpan {
		return 0, nil, nil
	}
	floor = GoroutineFloor(points, run)
	if from, to, found := sampleGap(floor, run); found {
		return 0, nil, fmt.Errorf("no sample of the goroutines from %s to %s of a run of %s: the samples stopped, the slope is unknown", from, to, run)
	}
	slope, _ = TheilSen(floor)
	return slope, floor, nil
}

// GoroutineFloor returns the series goroutineSlope takes the slope of: every
// sample of the run's last two thirds, the run's end left out, lowered to the
// lowest of the last three samples, itself and the two before it, those of
// the first third included. A sample after the load, its clients gone, is
// not in it.
func GoroutineFloor(points []Point, run time.Duration) []Point {
	var floor []Point
	for _, p := range points {
		if p.At < run/3 || p.At >= run {
			continue
		}
		lowest := p.Value
		for _, q := range points {
			if q.At > p.At-goroutineFloorSpan && q.At < p.At {
				lowest = min(lowest, q.Value)
			}
		}
		floor = append(floor, Point{At: p.At, Value: lowest})
	}
	return floor
}

// floorEnds returns the first and the last point of a floor, which the
// report shows beside its slope: a step that holds the floor to the end of
// the run shows there. A run without a floor has 0 at both.
func floorEnds(floor []Point) (start, end float64) {
	if len(floor) == 0 {
		return 0, 0
	}
	return floor[0].Value, floor[len(floor)-1].Value
}

// sampleGap finds the first stretch of goroutineGap or more without a point
// in the run's last two thirds: from their start or a point to the next
// point or the run's end. The points are in the order they were taken.
func sampleGap(points []Point, run time.Duration) (from, to time.Duration, found bool) {
	from = run / 3
	for _, p := range points {
		if p.At-from >= goroutineGap {
			return from, p.At, true
		}
		from = p.At
	}
	if run-from >= goroutineGap {
		return from, run, true
	}
	return 0, 0, false
}

// TheilSen returns the growth of a series per minute: the median of the
// slopes between all pairs of its points (the Theil-Sen estimator).
//
// The median is what makes the verdict repeatable. One brief dip or spike
// changes only the slopes of the pairs it takes part in, a minority, and the
// median ignores them. A line through the two end points, or a least-squares
// line, is pulled by that single point far enough to change the verdict
// between two runs of the same build.
//
// ok is false when no two points are apart in time, so there is no slope.
func TheilSen(points []Point) (perMinute float64, ok bool) {
	var slopes []float64
	for i := range points {
		for j := i + 1; j < len(points); j++ {
			elapsed := points[j].At - points[i].At
			if elapsed == 0 {
				continue
			}
			slopes = append(slopes, (points[j].Value-points[i].Value)/elapsed.Minutes())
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
