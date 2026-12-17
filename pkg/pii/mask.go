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

// String is a personal value: a name, an email, a document number. It
// prints as Mask wherever a value gets printed by accident (slog, fmt with
// any verb, JSON); only Reveal returns it, where the value is meant to go:
// into a ciphertext or an answer to the player.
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

// MarshalJSON writes the mask, so a struct holding a String carries no value
// when logged or sent as JSON.
func (String) MarshalJSON() ([]byte, error) { return []byte(`"` + Mask + `"`), nil }

// SensitiveKeys names, in lower case, the attributes that hold personal
// data. A log or span attribute whose last dot-separated segment matches
// one in any case is masked in logs by ReplaceAttr and dropped from spans
// by the Collector's attributes/pii processor
// (deploy/compose/otel-collector.yaml); a test keeps the two lists equal.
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

// ReplaceAttr is the slog.HandlerOptions.ReplaceAttr of every logger in the
// project. It writes Mask for an attribute named in SensitiveKeys, whatever
// its value and group depth, and for every attribute inside a group so
// named: slog.Group("email", ...) or WithGroup("email"). slog calls it for
// a group's attributes, never the group itself, and passes the enclosing
// group names in groups. A String value is masked by its LogValue already.
func ReplaceAttr(groups []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() == slog.KindGroup {
		return a
	}
	if IsSensitiveKey(a.Key) || slices.ContainsFunc(groups, IsSensitiveKey) {
		return slog.String(a.Key, Mask)
	}
	return a
}
