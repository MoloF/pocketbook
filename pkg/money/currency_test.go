package money

import "testing"

func TestParseCurrency(t *testing.T) {
	for _, code := range []string{
		"E",
		"EUR",
		"eur",
		"USDT",
		// Eight bytes, the width of the column.
		"USDTTRON",
		// Two characters of three bytes each.
		"€€",
	} {
		t.Run(code, func(t *testing.T) {
			c, err := ParseCurrency(code)
			if err != nil {
				t.Fatalf("ParseCurrency(%q): %v", code, err)
			}
			if c.String() != code || c.IsZero() {
				t.Errorf("ParseCurrency(%q) = %q, IsZero %t; want the code as written", code, c, c.IsZero())
			}
		})
	}
}

// PostgreSQL refuses the text of the last three with an error that aborts
// the transaction; the first two do not fit the column.
func TestParseCurrency_invalid(t *testing.T) {
	for _, tt := range []struct{ name, code string }{
		{name: "empty", code: ""},
		{name: "nine bytes", code: "USDTTRON1"},
		{name: "three characters of nine bytes", code: "€€€"},
		{name: "not UTF-8", code: "US\xff"},
		{name: "cut in a character", code: "\xe2\x82"},
		{name: "a zero byte", code: "US\x00"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if c, err := ParseCurrency(tt.code); err == nil {
				t.Errorf("ParseCurrency(%q) = %q, want an error", tt.code, c)
			}
		})
	}
}

func TestCurrency_zeroValue(t *testing.T) {
	var c Currency
	if !c.IsZero() || c.String() != "" {
		t.Errorf("the zero Currency is %q, IsZero %t; want no currency", c, c.IsZero())
	}
}

func TestCurrency_scan(t *testing.T) {
	for _, src := range []any{"EUR", []byte("EUR")} {
		var c Currency
		if err := c.Scan(src); err != nil {
			t.Fatalf("Scan(%#v): %v", src, err)
		}
		if c.String() != "EUR" {
			t.Errorf("Scan(%#v) = %q, want EUR", src, c)
		}
	}
	for _, src := range []any{nil, "", "USDTTRON1", 42} {
		var c Currency
		if err := c.Scan(src); err == nil {
			t.Errorf("Scan(%#v) = %q, want an error", src, c)
		}
	}
}

func TestCurrency_value(t *testing.T) {
	c, err := ParseCurrency("USDT")
	if err != nil {
		t.Fatal(err)
	}
	value, err := c.Value()
	if err != nil || value != "USDT" {
		t.Errorf("Value() = %#v, %v; want \"USDT\"", value, err)
	}
	// No currency is never written: wallet.accounts.currency has no CHECK
	// that would refuse the empty string.
	if value, err := (Currency{}).Value(); err == nil {
		t.Errorf("Value() of no currency = %#v, want an error", value)
	}
}

func TestNew(t *testing.T) {
	eur, err := ParseCurrency("EUR")
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(mustParse(t, "12.50"), eur)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if m.Amount().String() != "12.5" || m.Currency() != eur {
		t.Errorf("New(12.50, EUR) holds %s %s", m.Amount(), m.Currency())
	}

	if m, err := New(mustParse(t, "1"), Currency{}); err == nil {
		t.Errorf("New(1, no currency) = %s %q, want an error", m.Amount(), m.Currency())
	}
	var zero Money
	if !zero.Amount().IsZero() || !zero.Currency().IsZero() {
		t.Errorf("the zero Money is %s %q, want zero in no currency", zero.Amount(), zero.Currency())
	}
}
