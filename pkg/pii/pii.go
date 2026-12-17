// Package pii keeps personal data unreadable outside the moments it is
// used: a player's fields are sealed with AES-256-GCM under the player's
// own data key, an email is found by a blind index rather than decrypted,
// and a String value never reaches a log line.
//
// The keys derive from two secrets in player-service's environment. The
// package stores nothing and caches no key: the wrapped data keys live in
// the service's database, so destroying one shreds every field it sealed.
//
// Shared package (MEC-PACKAGES, MEC-PII).
package pii

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"
)

const (
	// MinSecretLength is the shortest secret a key is derived from.
	MinSecretLength = 32
	// keyLength fits both AES-256 and HMAC-SHA256.
	keyLength = 32
	// version leads every sealed field and wrapped key.
	version     = 1
	nonceLength = 12
	tagLength   = 16
	// Overhead is what sealing adds to a value: version, nonce and tag.
	Overhead = 1 + nonceLength + tagLength
	// WrappedKeyLength is the length of a wrapped data key.
	WrappedKeyLength = Overhead + keyLength
	// IndexLength is the length of a blind index.
	IndexLength = sha256.Size
)

// Distinct HKDF labels keep each secret's key to its own use.
const (
	masterLabel = "pocketbook/player/master-key/v1"
	indexLabel  = "pocketbook/player/blind-index/v1"
)

// ErrOpen means a value does not open: another key, player or field, or
// changed bytes. It says no more, on purpose.
var ErrOpen = errors.New("pii: the value does not open with this key and place")

// Keys holds player-service's master and blind-index keys.
type Keys struct {
	master cipher.AEAD
	index  []byte
}

// NewKeys derives the keys from the two secrets. A secret shorter than
// MinSecretLength, or the same secret twice, is refused, and the error
// names the environment variable at fault.
func NewKeys(masterSecret, indexSecret []byte) (*Keys, error) {
	switch {
	case len(masterSecret) < MinSecretLength:
		return nil, fmt.Errorf("PLAYER_MASTER_KEY: must be %d bytes at least", MinSecretLength)
	case len(indexSecret) < MinSecretLength:
		return nil, fmt.Errorf("PLAYER_BLIND_INDEX_KEY: must be %d bytes at least", MinSecretLength)
	case subtle.ConstantTimeCompare(masterSecret, indexSecret) == 1:
		return nil, errors.New("PLAYER_MASTER_KEY, PLAYER_BLIND_INDEX_KEY: must differ")
	}
	masterKey, err := hkdf.Key(sha256.New, masterSecret, nil, masterLabel, keyLength)
	if err != nil {
		return nil, fmt.Errorf("pii: derive the master key: %w", err)
	}
	indexKey, err := hkdf.Key(sha256.New, indexSecret, nil, indexLabel, keyLength)
	if err != nil {
		return nil, fmt.Errorf("pii: derive the key of the index: %w", err)
	}
	master, err := newAEAD(masterKey)
	if err != nil {
		return nil, err
	}
	return &Keys{master: master, index: indexKey}, nil
}

// NewDataKey returns a new data key: 32 random bytes.
func NewDataKey() ([]byte, error) {
	key := make([]byte, keyLength)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("pii: a new data key: %w", err)
	}
	return key, nil
}

// Wrap encrypts a player's data key under the master key.
func (k *Keys) Wrap(playerID string, dataKey []byte) ([]byte, error) {
	if len(dataKey) != keyLength {
		return nil, fmt.Errorf("pii: a data key has %d bytes, not %d", keyLength, len(dataKey))
	}
	return seal(k.master, dataKey, []byte(playerID))
}

// Unwrap decrypts a player's wrapped data key.
func (k *Keys) Unwrap(playerID string, wrapped []byte) ([]byte, error) {
	if len(wrapped) != WrappedKeyLength {
		return nil, ErrOpen
	}
	return open(k.master, wrapped, []byte(playerID))
}

// BlindIndex returns an email's blind index within a brand: HMAC-SHA256
// over the brand, a zero byte and the normalized email. Case and
// surrounding spaces leave the index unchanged; another brand changes it.
func (k *Keys) BlindIndex(brandID, email string) []byte {
	mac := hmac.New(sha256.New, k.index)
	mac.Write([]byte(brandID))
	mac.Write([]byte{0})
	mac.Write([]byte(NormalizeEmail(email)))
	return mac.Sum(nil)
}

// NormalizeEmail is the form an email is indexed in.
func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// Seal encrypts a player's field under the player's data key, binding the
// ciphertext to the player and the field name.
func Seal(dataKey []byte, playerID, field string, plaintext []byte) ([]byte, error) {
	aead, err := newAEAD(dataKey)
	if err != nil {
		return nil, err
	}
	return seal(aead, plaintext, fieldData(playerID, field))
}

// Open decrypts a field sealed by Seal for the same player and field.
func Open(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error) {
	aead, err := newAEAD(dataKey)
	if err != nil {
		return nil, err
	}
	return open(aead, sealed, fieldData(playerID, field))
}

// fieldData is a field's additional data. Neither the player ID nor the
// field name holds a zero byte, so no two places share it.
func fieldData(playerID, field string) []byte {
	return []byte(playerID + "\x00" + field)
}

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != keyLength {
		return nil, fmt.Errorf("pii: a key has %d bytes, not %d", len(key), keyLength)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("pii: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("pii: %w", err)
	}
	return aead, nil
}

func seal(aead cipher.AEAD, plaintext, additional []byte) ([]byte, error) {
	out := make([]byte, 1+nonceLength, Overhead+len(plaintext))
	out[0] = version
	if _, err := rand.Read(out[1:]); err != nil {
		return nil, fmt.Errorf("pii: a nonce: %w", err)
	}
	return aead.Seal(out, out[1:], plaintext, additional), nil
}

func open(aead cipher.AEAD, sealed, additional []byte) ([]byte, error) {
	if len(sealed) < Overhead || sealed[0] != version {
		return nil, ErrOpen
	}
	plaintext, err := aead.Open(nil, sealed[1:1+nonceLength], sealed[1+nonceLength:], additional)
	if err != nil {
		return nil, ErrOpen
	}
	return plaintext, nil
}
