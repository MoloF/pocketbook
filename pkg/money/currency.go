package money

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// MaxCurrencyBytes is the width of the currency columns, varchar(8), in
// bytes: the column counts characters and would take eight of three bytes
// each, which no code needs. ParseCurrency is the check; the constant is
// for the texts that state the rule.
const MaxCurrencyBytes = 8

// Currency is the code of a currency as it was written, such as "EUR" or
// "USDT", compared byte by byte: "eur" is another currency. The zero value
// is no currency.
//
// Which currencies a brand takes, and how many digits after the point
// each has, is not the type's to know: the scenarios hold those rules.
type Currency struct {
	code string
}

// ParseCurrency reads a currency's code: 1 to 8 bytes of UTF-8 without a
// zero byte. PostgreSQL refuses any other text with an error that aborts
// the transaction it came in, so the code is checked before it gets there.
func ParseCurrency(code string) (Currency, error) {
	switch {
	case code == "":
		return Currency{}, errors.New("money: the empty string is not a currency")
	case len(code) > MaxCurrencyBytes:
		return Currency{}, fmt.Errorf("money: the currency %q is longer than %d bytes", code, MaxCurrencyBytes)
	case !utf8.ValidString(code) || strings.Contains(code, "\x00"):
		return Currency{}, fmt.Errorf("money: the currency %q is not text the database can store", code)
	}
	return Currency{code: code}, nil
}

// String returns the code, empty for no currency.
func (c Currency) String() string {
	return c.code
}

// IsZero reports whether c is no currency.
func (c Currency) IsZero() bool {
	return c.code == ""
}

// Scan reads a currency column through ParseCurrency. NULL is an error, as
// for an Amount: a nullable column is read as text.
func (c *Currency) Scan(src any) error {
	var code string
	switch v := src.(type) {
	case string:
		code = v
	case []byte:
		code = string(v)
	case nil:
		return errors.New("money: cannot scan NULL into a Currency")
	default:
		return fmt.Errorf("money: cannot scan %T into a Currency", src)
	}

	parsed, err := ParseCurrency(code)
	if err != nil {
		return err
	}
	*c = parsed
	return nil
}

// Value gives the code to the database as text. No currency is an error:
// not every currency column has a CHECK that refuses the empty string.
func (c Currency) Value() (driver.Value, error) {
	if c.IsZero() {
		return nil, errors.New("money: no currency to write")
	}
	return c.code, nil
}
