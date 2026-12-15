package money

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

// mustParse is for the values a test itself wrote down.
func mustParse(t *testing.T, s string) Amount {
	t.Helper()
	a, err := Parse(s)
	if err != nil {
		t.Fatalf("Parse(%q): %v", s, err)
	}
	return a
}

func TestParseAndString(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "zero", in: "0", want: "0"},
		{name: "zero with a fraction", in: "0.00", want: "0"},
		{name: "minus zero", in: "-0", want: "0"},
		{name: "minus zero with a fraction", in: "-0.000", want: "0"},
		{name: "integer", in: "100", want: "100"},
		{name: "integer keeps its own zeros", in: "1200", want: "1200"},
		{name: "integer written with a fraction", in: "100.00", want: "100"},
		{name: "trailing zero is dropped", in: "12.50", want: "12.5"},
		{name: "no trailing zero to drop", in: "12.05", want: "12.05"},
		{name: "negative", in: "-12.340", want: "-12.34"},
		{name: "leading zeros", in: "007.10", want: "7.1"},
		{name: "less than one", in: "0.5", want: "0.5"},
		{name: "negative less than one", in: "-0.5", want: "-0.5"},
		{name: "smallest unit", in: "0.000000000000000001", want: "0.000000000000000001"},
		{name: "smallest negative unit", in: "-0.000000000000000001", want: "-0.000000000000000001"},
		{name: "18 digits after the point, the last a zero", in: "1.100000000000000000", want: "1.1"},
		{name: "what numeric(36,18) returns for 12.5", in: "12.500000000000000000", want: "12.5"},
		{name: "what numeric(36,18) returns for zero", in: "0.000000000000000000", want: "0"},
		{name: "18 digits before the point", in: "999999999999999999", want: "999999999999999999"},
		{name: "largest amount", in: "999999999999999999.999999999999999999", want: "999999999999999999.999999999999999999"},
		{name: "smallest amount", in: "-999999999999999999.999999999999999999", want: "-999999999999999999.999999999999999999"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, err := Parse(tt.in)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tt.in, err)
			}
			if got := a.String(); got != tt.want {
				t.Errorf("Parse(%q).String() = %q, want %q", tt.in, got, tt.want)
			}

			// The notation String gives is read back to the same amount and
			// printed the same way again.
			back, err := Parse(a.String())
			if err != nil {
				t.Fatalf("Parse(%q), the output of String: %v", a.String(), err)
			}
			if back.Cmp(a) != 0 {
				t.Errorf("Parse(%q) differs from the amount it was printed from", a.String())
			}
			if back.String() != tt.want {
				t.Errorf("printed twice: %q, want %q", back.String(), tt.want)
			}
		})
	}
}

func TestParseRejects(t *testing.T) {
	tests := []struct {
		name string
		in   string
	}{
		{name: "empty string", in: ""},
		{name: "space", in: " "},
		{name: "minus alone", in: "-"},
		{name: "point alone", in: "."},
		{name: "letters", in: "abc"},
		{name: "starts with the point", in: ".5"},
		{name: "ends with the point", in: "5."},
		{name: "two points", in: "1.2.3"},
		{name: "two points in a row", in: "1..2"},
		{name: "plus sign", in: "+1"},
		{name: "two minus signs", in: "--1"},
		{name: "minus after the point", in: "1.-5"},
		{name: "minus at the end", in: "1-"},
		{name: "Unicode minus", in: "−1"},
		{name: "exponent", in: "1e3"},
		{name: "capital exponent", in: "1E3"},
		{name: "negative exponent", in: "15e-1"},
		{name: "exponent after a fraction", in: "1.5e2"},
		{name: "leading space", in: " 1"},
		{name: "trailing space", in: "1 "},
		{name: "trailing newline", in: "1\n"},
		{name: "comma as the point", in: "1,5"},
		{name: "thousands separator", in: "1,000.00"},
		{name: "underscore", in: "1_000"},
		{name: "hexadecimal", in: "0x1F"},
		{name: "not a number", in: "NaN"},
		{name: "infinity", in: "Inf"},
		{name: "fullwidth digits", in: "１２"},
		{name: "quoted", in: `"1"`},

		// One digit more than numeric(36,18) holds, on either side.
		{name: "19 digits after the point", in: "0.0000000000000000001"},
		{name: "19 digits after the point, the last a zero", in: "1.0000000000000000000"},
		{name: "19 digits before the point", in: "1000000000000000000"},
		{name: "19 digits before the point, the first a zero", in: "0999999999999999999"},
		{name: "19 digits before the point, negative", in: "-1000000000000000000"},
		{name: "19 digits on both sides", in: "1000000000000000000.0000000000000000001"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, err := Parse(tt.in)
			if err == nil {
				t.Fatalf("Parse(%q) = %s, want an error", tt.in, a)
			}
			if !a.IsZero() {
				t.Errorf("Parse(%q) failed and still returned %s", tt.in, a)
			}
		})
	}
}

// A digit numeric(36,18) has no place for must stop Parse. Each of these
// inputs has a nearest amount that fits; returning it would change the sum
// of money without a word.
func TestParseDoesNotRound(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		rounded string
	}{
		{name: "19th digit rounds up", in: "0.0000000000000000015", rounded: "0.000000000000000002"},
		{name: "19th digit rounds down", in: "0.0000000000000000014", rounded: "0.000000000000000001"},
		{name: "nines round up to the next integer", in: "1.9999999999999999999", rounded: "2"},
		{name: "19th digit rounds to zero", in: "0.0000000000000000001", rounded: "0"},
		{name: "negative", in: "-12.3456789012345678905", rounded: "-12.345678901234567891"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, err := Parse(tt.in)
			if err == nil {
				t.Fatalf("Parse(%q) = %s, want an error (rounded it would be %s)", tt.in, a, tt.rounded)
			}
		})
	}
}

// The notation of money must not follow the package-level settings of the
// decimal library: any code in the process can change them.
func TestStringIgnoresLibrarySettings(t *testing.T) {
	trim, scientific := decimal.TrimTrailingZeros, decimal.UseScientificNotation
	t.Cleanup(func() {
		decimal.TrimTrailingZeros, decimal.UseScientificNotation = trim, scientific
	})

	tests := []struct {
		in   string
		want string
	}{
		{in: "12.50", want: "12.5"},
		{in: "1200", want: "1200"},
		{in: "0.00", want: "0"},
		{in: "-0.000000000000000010", want: "-0.00000000000000001"},
	}
	settings := []struct {
		trim       bool
		scientific bool
	}{
		{trim: true, scientific: false},
		{trim: false, scientific: false},
		{trim: true, scientific: true},
		{trim: false, scientific: true},
	}
	for _, s := range settings {
		decimal.TrimTrailingZeros, decimal.UseScientificNotation = s.trim, s.scientific
		for _, tt := range tests {
			if got := mustParse(t, tt.in).String(); got != tt.want {
				t.Errorf("TrimTrailingZeros=%v UseScientificNotation=%v: Parse(%q).String() = %q, want %q",
					s.trim, s.scientific, tt.in, got, tt.want)
			}
		}
	}
}

func TestZeroValue(t *testing.T) {
	var zero Amount
	if got := zero.String(); got != "0" {
		t.Errorf("String() = %q, want \"0\"", got)
	}
	if !zero.IsZero() {
		t.Error("IsZero() = false")
	}
	if got := zero.Sign(); got != 0 {
		t.Errorf("Sign() = %d, want 0", got)
	}
	if zero.Cmp(mustParse(t, "0.00")) != 0 {
		t.Error("the zero value differs from the parsed zero")
	}
	if got := zero.Add(mustParse(t, "1.5")).String(); got != "1.5" {
		t.Errorf("zero + 1.5 = %q", got)
	}
	if got := zero.Neg().String(); got != "0" {
		t.Errorf("-zero = %q, want \"0\"", got)
	}
}

func TestAddSubNeg(t *testing.T) {
	tests := []struct {
		name string
		a, b string
		sum  string
		diff string
	}{
		{name: "tenths that a binary float gets wrong", a: "0.1", b: "0.2", sum: "0.3", diff: "-0.1"},
		{name: "different numbers of decimals", a: "1.5", b: "0.25", sum: "1.75", diff: "1.25"},
		{name: "equal amounts", a: "12.50", b: "12.5", sum: "25", diff: "0"},
		{name: "debit and credit", a: "-100", b: "100", sum: "0", diff: "-200"},
		{name: "zero", a: "7.07", b: "0", sum: "7.07", diff: "7.07"},
		{name: "smallest units", a: "0.000000000000000001", b: "0.000000000000000002", sum: "0.000000000000000003", diff: "-0.000000000000000001"},
		{name: "largest and smallest together", a: "999999999999999999", b: "0.000000000000000001", sum: "999999999999999999.000000000000000001", diff: "999999999999999998.999999999999999999"},
		{name: "carry through all the decimals", a: "0.999999999999999999", b: "0.000000000000000001", sum: "1", diff: "0.999999999999999998"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := mustParse(t, tt.a), mustParse(t, tt.b)
			if got := a.Add(b).String(); got != tt.sum {
				t.Errorf("%s + %s = %s, want %s", tt.a, tt.b, got, tt.sum)
			}
			if got := b.Add(a).String(); got != tt.sum {
				t.Errorf("%s + %s = %s, want %s", tt.b, tt.a, got, tt.sum)
			}
			if got := a.Sub(b).String(); got != tt.diff {
				t.Errorf("%s - %s = %s, want %s", tt.a, tt.b, got, tt.diff)
			}
			if got := a.Add(b).Sub(b); got.Cmp(a) != 0 {
				t.Errorf("(%s + %s) - %s = %s, want %s", tt.a, tt.b, tt.b, got, a)
			}
			if got := a.Add(a.Neg()); !got.IsZero() {
				t.Errorf("%s + (-%s) = %s, want 0", tt.a, tt.a, got)
			}
			// The operands are values: an operation must leave them as they were.
			if a.String() != mustParse(t, tt.a).String() || b.String() != mustParse(t, tt.b).String() {
				t.Errorf("an operation changed its operands: %s, %s", a, b)
			}
		})
	}
}

// The payout of a bet is the stake times the odds, and the digits past the
// 18th are dropped toward zero: never rounded up (DEC-100136).
func TestMulTrunc(t *testing.T) {
	tests := []struct {
		name string
		a, b string
		want string
	}{
		{name: "a payout without a fraction", a: "10", b: "2.5", want: "25"},
		{name: "odds of two decimals", a: "12.34", b: "1.85", want: "22.829"},
		{name: "zero", a: "0", b: "3.1", want: "0"},
		{name: "exactly 18 decimals, nothing dropped", a: "0.333333333333333333", b: "3", want: "0.999999999999999999"},
		{name: "the 19th decimal is dropped, not rounded up", a: "1.000000000000000001", b: "1.5", want: "1.500000000000000001"},
		{name: "a product just under the next unit stays under it", a: "0.999999999999999999", b: "0.999999999999999999", want: "0.999999999999999998"},
		{name: "every digit past the 18th is dropped", a: "0.000000000000000001", b: "0.5", want: "0"},
		{name: "toward zero for a negative product", a: "-1.000000000000000001", b: "1.5", want: "-1.500000000000000001"},
		{name: "the largest product a column holds", a: "499999999999999999.5", b: "2", want: "999999999999999999"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := mustParse(t, tt.a), mustParse(t, tt.b)
			got, err := a.MulTrunc(b)
			if err != nil {
				t.Fatalf("%s × %s: %v", tt.a, tt.b, err)
			}
			if got.String() != tt.want {
				t.Errorf("%s × %s = %s, want %s", tt.a, tt.b, got, tt.want)
			}
			// What comes out goes into a column of money: it reads back
			// as itself.
			if back := mustParse(t, got.String()); back.Cmp(got) != 0 {
				t.Errorf("%s does not read back as itself", got)
			}
		})
	}

	for _, tt := range []struct{ a, b string }{
		{a: "999999999999999999", b: "2"},
		{a: "500000000000000000", b: "2"},
		{a: "-999999999999999999", b: "1.1"},
	} {
		if got, err := mustParse(t, tt.a).MulTrunc(mustParse(t, tt.b)); err == nil {
			t.Errorf("%s × %s = %s, want an error: more than 18 digits before the point", tt.a, tt.b, got)
		}
	}
}

func TestCmpAndSign(t *testing.T) {
	tests := []struct {
		name  string
		a, b  string
		cmp   int
		signA int
	}{
		{name: "less", a: "1", b: "2", cmp: -1, signA: 1},
		{name: "greater", a: "2", b: "1", cmp: 1, signA: 1},
		{name: "equal, written differently", a: "12.50", b: "12.5", cmp: 0, signA: 1},
		{name: "zeros", a: "0", b: "-0.00", cmp: 0, signA: 0},
		{name: "negative and positive", a: "-0.000000000000000001", b: "0.000000000000000001", cmp: -1, signA: -1},
		{name: "negative and zero", a: "-5", b: "0", cmp: -1, signA: -1},
		{name: "differ in the 18th decimal", a: "1.000000000000000001", b: "1", cmp: 1, signA: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := mustParse(t, tt.a), mustParse(t, tt.b)
			if got := a.Cmp(b); got != tt.cmp {
				t.Errorf("%s.Cmp(%s) = %d, want %d", tt.a, tt.b, got, tt.cmp)
			}
			if got := b.Cmp(a); got != -tt.cmp {
				t.Errorf("%s.Cmp(%s) = %d, want %d", tt.b, tt.a, got, -tt.cmp)
			}
			if got := a.Sign(); got != tt.signA {
				t.Errorf("%s.Sign() = %d, want %d", tt.a, got, tt.signA)
			}
			if got := a.IsZero(); got != (tt.signA == 0) {
				t.Errorf("%s.IsZero() = %v", tt.a, got)
			}
		})
	}
}

func TestScan(t *testing.T) {
	tests := []struct {
		name    string
		src     any
		want    string
		wantErr bool
	}{
		{name: "text of numeric(36,18)", src: "12.500000000000000000", want: "12.5"},
		{name: "bytes", src: []byte("-0.000000000000000001"), want: "-0.000000000000000001"},
		{name: "zero", src: "0.000000000000000000", want: "0"},
		{name: "largest amount", src: "999999999999999999.999999999999999999", want: "999999999999999999.999999999999999999"},
		{name: "NULL", src: nil, wantErr: true},
		{name: "float64", src: float64(12.5), wantErr: true},
		{name: "float32", src: float32(12.5), wantErr: true},
		{name: "int64", src: int64(12), wantErr: true},
		{name: "bool", src: true, wantErr: true},
		{name: "empty text", src: "", wantErr: true},
		{name: "not a number", src: "NaN", wantErr: true},
		{name: "19 digits after the point", src: "0.0000000000000000001", wantErr: true},
		{name: "19 digits before the point", src: []byte("1000000000000000000"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A failed Scan must leave the previous value alone.
			a := mustParse(t, "777")
			err := a.Scan(tt.src)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Scan(%#v) = %s, want an error", tt.src, a)
				}
				if got := a.String(); got != "777" {
					t.Errorf("a failed Scan changed the amount to %s", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Scan(%#v): %v", tt.src, err)
			}
			if got := a.String(); got != tt.want {
				t.Errorf("Scan(%#v) gives %s, want %s", tt.src, got, tt.want)
			}
		})
	}
}

func TestValue(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{in: "12.50", want: "12.5"},
		{in: "-0.000000000000000001", want: "-0.000000000000000001"},
		{in: "0.00", want: "0"},
		{in: "999999999999999999.999999999999999999", want: "999999999999999999.999999999999999999"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			a := mustParse(t, tt.in)
			value, err := a.Value()
			if err != nil {
				t.Fatalf("Value(): %v", err)
			}
			text, ok := value.(string)
			if !ok {
				t.Fatalf("Value() = %#v, want a string", value)
			}
			if text != tt.want {
				t.Errorf("Value() = %q, want %q", text, tt.want)
			}

			// What Value writes, Scan reads back.
			var back Amount
			if err := back.Scan(text); err != nil {
				t.Fatalf("Scan(%q): %v", text, err)
			}
			if back.Cmp(a) != 0 {
				t.Errorf("Scan(Value()) = %s, want %s", back, a)
			}
		})
	}
}

// FuzzParse checks what must hold for any input Parse accepts: the amount
// fits numeric(36,18), its notation is the canonical one, and the notation
// is read back to the same amount. Without -fuzz the test runs on the seeds
// below.
func FuzzParse(f *testing.F) {
	seeds := []string{
		"", "0", "-0", "0.0", "1", "-1", "12.50", "007", "1200",
		"0.000000000000000001", "999999999999999999.999999999999999999",
		"0.0000000000000000001", "1000000000000000000",
		"1e3", "1E-3", "+1", ".5", "5.", "1..2", "--1", "1,5", " 1", "NaN", "−1",
	}
	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, in string) {
		a, err := Parse(in)
		if err != nil {
			return
		}

		out := a.String()
		integer, fraction, hasPoint := strings.Cut(strings.TrimPrefix(out, "-"), ".")
		if !isDigits(integer) || (hasPoint && !isDigits(fraction)) {
			t.Fatalf("Parse(%q).String() = %q: not the notation Parse reads", in, out)
		}
		if len(integer) > maxIntegerDigits || len(fraction) > maxFractionDigits {
			t.Fatalf("Parse(%q).String() = %q: does not fit numeric(36,18)", in, out)
		}
		if len(integer) > 1 && integer[0] == '0' {
			t.Fatalf("Parse(%q).String() = %q: a leading zero", in, out)
		}
		if hasPoint && strings.HasSuffix(fraction, "0") {
			t.Fatalf("Parse(%q).String() = %q: a trailing zero", in, out)
		}
		if out == "-0" {
			t.Fatalf("Parse(%q).String() = %q: zero has no sign", in, out)
		}

		back, err := Parse(out)
		if err != nil {
			t.Fatalf("Parse(%q), the output of String for %q: %v", out, in, err)
		}
		if back.Cmp(a) != 0 || back.String() != out {
			t.Fatalf("Parse(%q) printed %q, which reads back as %q", in, out, back)
		}
	})
}

// Money never becomes a binary floating-point number and is never built
// from one, and that must not rest on a promise: the test reads the source
// of the package and fails on any mention of float32 or float64 outside the
// tests. A function or a method that takes or returns a float cannot be
// written without one.
func TestPackageHasNoFloat(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package directory: %v", err)
	}

	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		checked++

		ast.Inspect(file, func(node ast.Node) bool {
			ident, ok := node.(*ast.Ident)
			if ok && (ident.Name == "float32" || ident.Name == "float64") {
				t.Errorf("%s: %s in the money package", fset.Position(ident.Pos()), ident.Name)
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no source file of the package was checked")
	}
}

// Places counts the digits after the point of the value, as String writes
// it: a currency with two decimals takes 12.50 and refuses 12.505.
func TestPlaces(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want int
	}{
		{in: "12", want: 0},
		{in: "12.00", want: 0},
		{in: "1200", want: 0},
		{in: "12.5", want: 1},
		{in: "12.50", want: 1},
		{in: "12.05", want: 2},
		{in: "12.505", want: 3},
		{in: "-0.001", want: 3},
		{in: "0", want: 0},
		{in: "0.000000000000000001", want: 18},
	} {
		t.Run(tt.in, func(t *testing.T) {
			if got := mustParse(t, tt.in).Places(); got != tt.want {
				t.Errorf("Places(%s) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
}
