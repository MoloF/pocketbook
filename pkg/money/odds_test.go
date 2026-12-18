package money

import (
	"errors"
	"testing"
)

// mustOdds is for the odds a test itself wrote down.
func mustOdds(t *testing.T, s string) Odds {
	t.Helper()
	o, err := ParseOdds(s)
	if err != nil {
		t.Fatalf("ParseOdds(%q): %v", s, err)
	}
	return o
}

// Odds print as Amount.String prints the same number, so the odds of
// events, answers and idempotency hashes read as before the type.
func TestParseOdds(t *testing.T) {
	for _, tt := range []struct{ in, want string }{
		{in: "1.85", want: "1.85"},
		{in: "1.90", want: "1.9"},
		{in: "1.01", want: "1.01"},
		{in: "2", want: "2"},
		{in: "1.000000000000000001", want: "1.000000000000000001"},
		{in: "999999999999999999.999999999999999999", want: "999999999999999999.999999999999999999"},
	} {
		t.Run(tt.in, func(t *testing.T) {
			o := mustOdds(t, tt.in)
			if o.String() != tt.want || o.String() != mustParse(t, tt.in).String() {
				t.Errorf("ParseOdds(%q).String() = %q, want %q as Amount writes it", tt.in, o, tt.want)
			}
		})
	}
}

// Text Parse refuses is refused with Parse's own error, which the
// dead-letter reasons quote; a number of 1 or less with ErrOddsNotAboveOne.
func TestParseOdds_invalid(t *testing.T) {
	for _, in := range []string{"", "abc", "1e3", "+2", "0.0000000000000000001"} {
		_, err := ParseOdds(in)
		_, parseErr := Parse(in)
		if err == nil || parseErr == nil || err.Error() != parseErr.Error() {
			t.Errorf("ParseOdds(%q): error = %v, want Parse's: %v", in, err, parseErr)
		}
	}
	for _, in := range []string{"1", "1.00", "0.99", "0", "-2"} {
		if o, err := ParseOdds(in); !errors.Is(err, ErrOddsNotAboveOne) {
			t.Errorf("ParseOdds(%q) = %s, %v; want ErrOddsNotAboveOne", in, o, err)
		}
	}
}

func TestOdds_cmp(t *testing.T) {
	low, high := mustOdds(t, "1.85"), mustOdds(t, "1.9")
	if low.Cmp(high) != -1 || high.Cmp(low) != 1 || high.Cmp(mustOdds(t, "1.90")) != 0 {
		t.Errorf("1.85 against 1.9: %d and %d, 1.9 against 1.90: %d", low.Cmp(high), high.Cmp(low), high.Cmp(mustOdds(t, "1.90")))
	}
}

// The odds columns take what Value writes and give it back to Scan, which
// refuses what ParseOdds refuses.
func TestOdds_scan(t *testing.T) {
	o := mustOdds(t, "1.85")
	value, err := o.Value()
	if err != nil || value != "1.85" {
		t.Fatalf("Value() = %#v, %v; want \"1.85\"", value, err)
	}
	for _, src := range []any{value, []byte("1.850000000000000000")} {
		var back Odds
		if err := back.Scan(src); err != nil {
			t.Fatalf("Scan(%#v): %v", src, err)
		}
		if back.Cmp(o) != 0 {
			t.Errorf("Scan(%#v) = %s, want %s", src, back, o)
		}
	}
	for _, src := range []any{nil, "abc", "1", "0.5", 42} {
		var back Odds
		if err := back.Scan(src); err == nil {
			t.Errorf("Scan(%#v) = %s, want an error", src, back)
		}
	}
}

// A stake times odds: MulTrunc takes Odds, so a stake cannot be multiplied
// by another stake.
func TestMulTrunc_odds(t *testing.T) {
	payout, err := mustParse(t, "10").MulTrunc(mustOdds(t, "1.95"))
	if err != nil || payout.String() != "19.5" {
		t.Errorf("10 × 1.95 = %s, %v; want 19.5", payout, err)
	}
}
