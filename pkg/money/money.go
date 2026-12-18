// Package money holds Amount, the type every sum of money in the project
// goes through, and the values that travel with it: a Currency, an amount
// in its currency as Money, and a bet's Odds. An Amount is an exact
// decimal: it is never built from a binary float nor turned into one, and
// nothing in the package rounds. The one function that drops digits says so
// in its name: MulTrunc.
//
// Shared package (MEC-PACKAGES).
package money

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/shopspring/decimal"
)

// The columns that hold money are numeric(36,18): at most 18 digits before
// the decimal point and at most 18 after it.
const (
	maxIntegerDigits  = 18
	maxFractionDigits = 18
)

// Amount is a sum of money: positive, negative (a ledger entry that debits an
// account) or zero. The zero value is the amount zero.
//
// Compare amounts with Cmp, never with ==: two equal amounts can differ in
// how they are held inside, as 12.5 and 12.50 do.
type Amount struct {
	d decimal.Decimal
}

// Parse reads the decimal notation of an amount: an optional minus sign,
// digits, then optionally a point and more digits. Everything else is an
// error: a plus sign, an exponent, spaces, a number that starts or ends with
// the point.
//
// A number with more than 18 digits on either side of the point is an error
// as well, because numeric(36,18) cannot hold it exactly. The digits are
// counted as written, leading and trailing zeros included. Parse never
// rounds.
//
// The empty string is an error. Where a contract uses it for "no value", the
// caller decides what an absent value means: it is not the amount zero.
func Parse(s string) (Amount, error) {
	if s == "" {
		return Amount{}, errors.New("money: the empty string is not an amount")
	}

	integer, fraction, hasPoint := strings.Cut(strings.TrimPrefix(s, "-"), ".")
	if !isDigits(integer) || (hasPoint && !isDigits(fraction)) {
		return Amount{}, fmt.Errorf("money: %q is not a decimal number", s)
	}
	if len(integer) > maxIntegerDigits {
		return Amount{}, fmt.Errorf("money: %q has more than %d digits before the point", s, maxIntegerDigits)
	}
	if len(fraction) > maxFractionDigits {
		return Amount{}, fmt.Errorf("money: %q has more than %d digits after the point", s, maxFractionDigits)
	}

	d, err := decimal.NewFromString(s)
	if err != nil {
		return Amount{}, fmt.Errorf("money: parse %q: %w", s, err)
	}
	return Amount{d: d}, nil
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

// String returns the amount's single notation for events, API answers and
// the database: no exponent and no trailing zeros, so 12.50 is "12.5" and
// zero is "0". Parse reads it back to the same amount.
func (a Amount) String() string {
	// Not Decimal.String: its output follows TrimTrailingZeros and
	// UseScientificNotation, package-level settings of the library that any
	// code in the process can change. Normalize drops the trailing zeros,
	// and StringFixed with exactly the places that are left prints the value
	// as it is, with nothing to round.
	normalized := a.d.Normalize()
	return normalized.StringFixed(-normalized.Exponent())
}

// Places returns the digits after the point as String writes them, so
// trailing zeros do not count: 1 for 12.50 and 12.5, 0 for 12 and 12.00. A
// currency with n decimals takes amounts whose Places is at most n.
func (a Amount) Places() int {
	if exponent := a.d.Normalize().Exponent(); exponent < 0 {
		return int(-exponent)
	}
	return 0
}

// Add returns a + b. The sum is exact and not checked against the column's
// range: the database rejects a sum that does not fit numeric(36,18) when
// it is stored.
func (a Amount) Add(b Amount) Amount {
	return Amount{d: a.d.Add(b.d)}
}

// Sub returns a - b, exact and unchecked like Add.
func (a Amount) Sub(b Amount) Amount {
	return Amount{d: a.d.Sub(b.d)}
}

// MulTrunc returns a × odds with every digit past the 18th decimal place
// dropped toward zero: a product of two 18-place numbers has up to 36
// places, and money columns hold 18. Nothing rounds up, so a stake × odds
// payout never gives the player a fraction the product did not reach.
//
// A product with more than 18 digits before the point is an error: no money
// column could hold it.
func (a Amount) MulTrunc(odds Odds) (Amount, error) {
	product := a.d.Mul(odds.a.d).Truncate(maxFractionDigits)
	if product.Abs().Cmp(integerLimit) >= 0 {
		return Amount{}, fmt.Errorf("money: %s × %s has more than %d digits before the point", a, odds, maxIntegerDigits)
	}
	return Amount{d: product}, nil
}

// integerLimit is the least amount with more than maxIntegerDigits digits
// before the point: 10^18.
var integerLimit = decimal.New(1, maxIntegerDigits)

// Neg returns -a.
func (a Amount) Neg() Amount {
	return Amount{d: a.d.Neg()}
}

// Cmp returns -1 when a < b, 0 when a equals b and +1 when a > b.
func (a Amount) Cmp(b Amount) int {
	return a.d.Cmp(b.d)
}

// Sign returns -1 for a negative amount, 0 for zero and +1 for a positive
// one.
func (a Amount) Sign() int {
	return a.d.Sign()
}

// IsZero reports whether the amount is zero.
func (a Amount) IsZero() bool {
	return a.d.Sign() == 0
}

// Scan reads a numeric column. The driver hands the value over as text,
// which goes through Parse, so a value the column could not have held is an
// error here too. NULL is an error: an Amount always has a value.
func (a *Amount) Scan(src any) error {
	var text string
	switch v := src.(type) {
	case string:
		text = v
	case []byte:
		text = string(v)
	case nil:
		return errors.New("money: cannot scan NULL into an Amount")
	default:
		return fmt.Errorf("money: cannot scan %T into an Amount", src)
	}

	parsed, err := Parse(text)
	if err != nil {
		return err
	}
	*a = parsed
	return nil
}

// Value gives the amount to the database as text, which numeric reads
// exactly.
func (a Amount) Value() (driver.Value, error) {
	return a.String(), nil
}

// Money is an amount in its currency: one sum of a bet or a deposit. Where
// several amounts share a currency, as the two of a balance or a stake and
// its payout do, one Currency goes beside plain Amounts instead.
//
// The zero value is the amount zero in no currency, which New never
// returns.
type Money struct {
	amount   Amount
	currency Currency
}

// New returns the amount in the currency. No currency is an error: an
// amount of no currency is no one's money.
func New(amount Amount, currency Currency) (Money, error) {
	if currency.IsZero() {
		return Money{}, errors.New("money: an amount needs a currency")
	}
	return Money{amount: amount, currency: currency}, nil
}

// Amount returns the amount.
func (m Money) Amount() Amount {
	return m.amount
}

// Currency returns the currency, no currency for the zero Money.
func (m Money) Currency() Currency {
	return m.currency
}
