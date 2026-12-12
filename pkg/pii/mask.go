package pii

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
)

// Mask is what a log line, a %v or a JSON body shows in place of personal
// data.
const Mask = "***"

// String is a personal value: a name, an email, a number of a document. It
// prints as Mask everywhere a value is printed by accident — slog, fmt with
// any verb, JSON — and gives itself up only through Reveal, which the code
// calls where the value is meant to go: a ciphertext, an answer to the
// player.
type String string

// Reveal returns the value itself.
func (s String) Reveal() string { return string(s) }

// LogValue is what slog writes.
func (String) LogValue() slog.Value { return slog.StringValue(Mask) }

// String is what %v and %s print.
func (String) String() string { return Mask }

// GoString is what %#v prints.
func (String) GoString() string { return Mask }

// Format prints the mask for every verb, %q and %x included.
func (String) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(Mask)) }

// MarshalJSON writes the mask: a struct that holds a String and is logged or
// sent as JSON does not carry the value.
func (String) MarshalJSON() ([]byte, error) { return []byte(`"` + Mask + `"`), nil }

// SensitiveKeys are the names of attributes that hold personal data, in
// lower case. A log attribute or a span attribute whose name ends with one
// of them, after the last dot and in any case, is masked in the logs
// (ReplaceAttr) and removed from the spans by the Collector, whose
// processor attributes/pii lists the same names
// (deploy/compose/otel-collector.yaml); a test holds the two lists equal.
var SensitiveKeys = []string{
	"email",
	"full_name",
	"first_name",
	"last_name",
	"document_number",
	"phone",
	"address",
	"birth_date",
	"password",
	"authorization",
}

// IsSensitiveKey reports whether an attribute named key holds personal data:
// its last segment after a dot is one of SensitiveKeys, in any case.
func IsSensitiveKey(key string) bool {
	if i := strings.LastIndexByte(key, '.'); i >= 0 {
		key = key[i+1:]
	}
	return slices.Contains(SensitiveKeys, strings.ToLower(key))
}

// ReplaceAttr is the ReplaceAttr of slog.HandlerOptions for every logger of
// the project: an attribute named by SensitiveKeys is written as Mask,
// whatever its value and however deep its group, and so is every attribute
// inside a group so named, slog.Group("email", ...) or WithGroup("email").
// slog calls it for the attributes of a group, never for the group itself,
// and names the groups around an attribute in groups. A value of type
// String is masked by its LogValue already.
func ReplaceAttr(groups []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() == slog.KindGroup {
		return a
	}
	if IsSensitiveKey(a.Key) || slices.ContainsFunc(groups, IsSensitiveKey) {
		return slog.String(a.Key, Mask)
	}
	return a
}
