package profile

import (
	"strings"
	"unicode/utf8"

	"github.com/MoloF/pocketbook/pkg/pii"
)

// The limits of the personal fields, in bytes: the columns hold the
// ciphertexts of exactly these lengths.
const (
	MaxNameBytes     = 200
	MaxEmailBytes    = 254
	MaxDocumentBytes = 64
)

// The limits of the other values a request brings.
const (
	// MaxCurrencyLength is the width of the currency column.
	MaxCurrencyLength = 8
	// MaxKeyBytes bounds a sign-up's Idempotency-Key; only its SHA-256 is
	// kept.
	MaxKeyBytes = 128
	// MaxActorBytes bounds a staff member's subject in the journal.
	MaxActorBytes = 255
)

// maxLoginBytes bounds a login's issuer and user id.
const maxLoginBytes = 255

// ValidName reports whether a full name is 1 to MaxNameBytes bytes of UTF-8,
// not only spaces.
func ValidName(name pii.String) bool {
	value := name.Reveal()
	return len(value) <= MaxNameBytes && strings.TrimSpace(value) != "" && utf8.ValidString(value)
}

// ValidEmail reports whether an email is an address of at most MaxEmailBytes
// bytes: a local part and a domain around one @, no space.
func ValidEmail(email pii.String) bool {
	value := email.Reveal()
	local, domain, found := strings.Cut(value, "@")
	return len(value) <= MaxEmailBytes && found && local != "" && domain != "" && !strings.Contains(domain, "@") &&
		!strings.ContainsAny(value, " \t\r\n") && utf8.ValidString(value)
}

// ValidDocument reports whether a document number is 1 to MaxDocumentBytes
// bytes of UTF-8.
func ValidDocument(document pii.String) bool {
	n := len(document.Reveal())
	return n > 0 && n <= MaxDocumentBytes && utf8.ValidString(document.Reveal())
}

// ValidKey reports whether a sign-up's Idempotency-Key is 1 to MaxKeyBytes
// bytes.
func ValidKey(key string) bool {
	return key != "" && len(key) <= MaxKeyBytes
}

// ValidIssuer reports whether an issuer is a realm's URL the links table
// takes.
func ValidIssuer(issuer string) bool {
	return (strings.HasPrefix(issuer, "https://") || strings.HasPrefix(issuer, "http://")) && len(issuer) <= maxLoginBytes
}

// ValidUserID reports whether a user id is 1 to maxLoginBytes bytes.
func ValidUserID(user string) bool {
	return user != "" && len(user) <= maxLoginBytes
}
