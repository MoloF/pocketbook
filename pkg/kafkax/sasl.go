package kafkax

import (
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// SASL is the account a client signs in to Kafka with, by SCRAM-SHA-512.
//
// The zero value signs in as no one: the client speaks PLAINTEXT, as to the
// broker of the compose stand, with the very options it had before accounts
// existed.
type SASL struct {
	Username string
	Password string
}

// Validate tells whether the account is whole: a username with a password,
// or neither of them.
func (s SASL) Validate() error {
	if (s.Username == "") != (s.Password == "") {
		return errors.New("kafka sasl: the username and the password go together, and one of them is empty")
	}
	return nil
}

// options are the client options that sign in, and none for the zero
// value.
func (s SASL) options() []kgo.Opt {
	if s.Username == "" {
		return nil
	}
	return []kgo.Opt{kgo.SASL(scram.Auth{User: s.Username, Pass: s.Password}.AsSha512Mechanism())}
}
