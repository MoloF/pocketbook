package line

import (
	"errors"
	"fmt"

	"github.com/shopspring/decimal"

	"github.com/MoloF/pocketbook/pkg/money"
)

// minOdds is the lowest odds the line offers: odds of 1 or less would give a
// winner back no more than the stake, and wallet-service refuses them.
var minOdds = decimal.RequireFromString("1.01")

var hundred = decimal.NewFromInt(100)

// parseRawOdds reads the raw odds of the feed. They are a decimal number in
// the notation of the contracts, the one money.Parse reads, and above 1.
func parseRawOdds(raw string) (decimal.Decimal, error) {
	if _, err := money.Parse(raw); err != nil {
		return decimal.Decimal{}, err
	}
	odds := decimal.RequireFromString(raw)
	if odds.Cmp(decimal.NewFromInt(1)) <= 0 {
		return decimal.Decimal{}, fmt.Errorf("the raw odds %s are not above 1", raw)
	}
	return odds, nil
}

// parseMargin reads LINE_MARGIN: a decimal number from 0 up to, not
// including, 1.
func parseMargin(margin string) (decimal.Decimal, error) {
	if _, err := money.Parse(margin); err != nil {
		return decimal.Decimal{}, err
	}
	m := decimal.RequireFromString(margin)
	if m.Sign() < 0 || m.Cmp(decimal.NewFromInt(1)) >= 0 {
		return decimal.Decimal{}, errors.New("want a number from 0 up to 1, such as 0.05")
	}
	return m, nil
}

// withMargin returns the odds the line offers for the raw odds of the feed:
// raw / (1 + margin), rounded down to two decimal places, and minOdds at the
// least, as a decimal string with two places such as "1.90".
//
// Rounded down, never to the nearest: the house keeps at least its margin.
// The quotient is cut exactly, by an integer division of the hundredths, not
// after a division to some number of digits, which could round a value just
// below a hundredth up to it.
func withMargin(raw, margin decimal.Decimal) string {
	hundredths, _ := raw.Mul(hundred).QuoRem(decimal.NewFromInt(1).Add(margin), 0)
	odds := hundredths.Shift(-2)
	if odds.Cmp(minOdds) < 0 {
		odds = minOdds
	}
	return odds.StringFixed(2)
}
