package scenario

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Steps turns a duration into steps of the feed: the rate counts steps a
// second, so 120s at 100 steps a second is 12 000 steps. The seconds and
// the rest of the duration are multiplied apart, so that a long duration at
// a high rate does not overflow.
func Steps(d time.Duration, rate int) int {
	return int(int64(d/time.Second)*int64(rate) + int64(d%time.Second)*int64(rate)/int64(time.Second))
}

// ParseShare reads a share as parts per 10 000: "0.10" is 1000.
func ParseShare(value string) (int, error) {
	parts, err := parseScaled(value, shareScale)
	if err != nil {
		return 0, err
	}
	if parts > shareScale {
		return 0, errors.New("must be between 0 and 1")
	}
	return parts, nil
}

// ParseOdds reads raw odds as hundredths: "1.85" is 185.
func ParseOdds(value string) (int, error) {
	return parseScaled(value, OddsScale)
}

// parseScaled reads a decimal number without a sign as a whole number of
// the smallest unit of scale: with scale 100, "1.85" is 185 and "2" is 200.
// A number with more decimals than the scale holds is an error and not a
// rounded value: a feed that rounds its own parameters cannot be explained.
func parseScaled(value string, scale int) (int, error) {
	decimals := 0
	for unit := scale; unit > 1; unit /= 10 {
		decimals++
	}

	integer, fraction, hasPoint := strings.Cut(value, ".")
	if !isDigits(integer) || (hasPoint && !isDigits(fraction)) {
		return 0, fmt.Errorf("%q is not a decimal number", value)
	}
	if len(fraction) > decimals {
		return 0, fmt.Errorf("%q has more than %d digits after the point", value, decimals)
	}

	scaled, err := strconv.Atoi(integer + fraction + strings.Repeat("0", decimals-len(fraction)))
	if err != nil {
		return 0, fmt.Errorf("%q is not a number this machine can hold", value)
	}
	return scaled, nil
}

// isDigits reports whether s is one or more of the characters 0 to 9.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
