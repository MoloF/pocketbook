package measuretest

import (
	"math"
	"time"
)

// Flat is a series that stands at level all through the run.
func Flat(level float64) func(time.Duration) float64 {
	return func(time.Duration) float64 { return level }
}

// Growing is a series that starts at start and climbs perMinute a minute.
func Growing(start, perMinute float64) func(time.Duration) float64 {
	return func(at time.Duration) float64 { return start + perMinute*at.Minutes() }
}

// Near tells whether two numbers differ by no more than the rounding of a
// slope: less than a billionth.
func Near(got, want float64) bool {
	return math.Abs(got-want) < 1e-9
}
