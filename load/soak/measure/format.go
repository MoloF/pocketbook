package measure

import (
	"math"
	"strconv"
)

// Format prints a value with at most three decimals.
func Format(value float64) string {
	return strconv.FormatFloat(Round(value), 'f', -1, 64)
}

// Round rounds a value to three decimals. A value just under zero rounds to
// 0, never to "-0".
func Round(value float64) float64 {
	r := math.Round(value*1000) / 1000
	if r == 0 {
		return 0
	}
	return r
}

// measured drops a value of a process that is zero: a footprint is read on
// macOS alone, and a report of Linux has none.
func measured(value *float64) *float64 {
	if value == nil || *value == 0 {
		return nil
	}
	return value
}
