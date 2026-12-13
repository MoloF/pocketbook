// Package uuidv7 calls every generator of github.com/google/uuid that
// RULE-UUID-V7 forbids on purpose, once each, and the two it allows,
// uuid.NewV7 and uuid.NewV7FromReader, once each more. `make lint` fails
// unless forbidigo rejects the twelve forbidden calls, and only them: the
// calls of NewV7 and NewV7FromReader have to pass.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package uuidv7

import (
	"crypto/rand"
	"crypto/sha256"

	"github.com/google/uuid"
)

// Forbidden makes one identifier with each generator the rule forbids.
func Forbidden() []string {
	name := []byte("pocketbook")
	return []string{
		uuid.New().String(),
		uuid.NewString(),
		uuid.Must(uuid.NewRandom()).String(),
		uuid.Must(uuid.NewRandomFromReader(rand.Reader)).String(),
		uuid.Must(uuid.NewUUID()).String(),
		uuid.Must(uuid.NewV6()).String(),
		uuid.Must(uuid.NewDCEGroup()).String(),
		uuid.Must(uuid.NewDCEPerson()).String(),
		uuid.Must(uuid.NewDCESecurity(uuid.Person, 1)).String(),
		uuid.NewMD5(uuid.NameSpaceURL, name).String(),
		uuid.NewSHA1(uuid.NameSpaceURL, name).String(),
		uuid.NewHash(sha256.New(), uuid.NameSpaceURL, name, 8).String(),
	}
}

// Allowed makes one identifier with each generator the rule allows.
func Allowed() []string {
	return []string{
		uuid.Must(uuid.NewV7()).String(),
		uuid.Must(uuid.NewV7FromReader(rand.Reader)).String(),
	}
}
