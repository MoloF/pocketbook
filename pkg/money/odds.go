package money

import (
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/shopspring/decimal"
)

// Odds are a bet's decimal odds: what a winning bet pays in all for each
// unit of its stake. They are an Amount inside and print as one, so the
// odds of events, answers and idempotency hashes read as before; the type
// of their own keeps a stake out of the odds' place in a call.
type Odds struct {
	a Amount
}

// ErrOddsNotAboveOne means that the odds are 1 or less: they would pay a
// winner back no more than the stake.
var ErrOddsNotAboveOne = errors.New("money: the odds must be above 1")

// one is the odds that pay back the stake and no more.
var one = Amount{d: decimal.New(1, 0)}

// ParseOdds reads odds in the notation Parse reads, refusing what Parse
// refuses with its error, and odds of 1 or less with ErrOddsNotAboveOne.
func ParseOdds(s string) (Odds, error) {
	a, err := Parse(s)
	if err != nil {
		return Odds{}, err
	}
	if a.Cmp(one) <= 0 {
		return Odds{}, fmt.Errorf("%w: %q", ErrOddsNotAboveOne, s)
	}
	return Odds{a: a}, nil
}

// String returns the odds as Amount.String writes them: "1.9" for 1.90.
func (o Odds) String() string {
	return o.a.String()
}

// Cmp returns -1 when o < p, 0 when they are equal and +1 when o > p.
func (o Odds) Cmp(p Odds) int {
	return o.a.Cmp(p.a)
}

// Scan reads an odds column: as an Amount, then above 1 as ParseOdds wants
// them.
func (o *Odds) Scan(src any) error {
	var a Amount
	if err := a.Scan(src); err != nil {
		return err
	}
	if a.Cmp(one) <= 0 {
		return fmt.Errorf("%w: %s", ErrOddsNotAboveOne, a)
	}
	*o = Odds{a: a}
	return nil
}

// Value gives the odds to the database as an Amount's text.
func (o Odds) Value() (driver.Value, error) {
	return o.a.Value()
}
