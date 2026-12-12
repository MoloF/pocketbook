// Package pii keeps personal data unreadable outside the moments it is used
// (MEC-PII): the fields of a player are encrypted in the application with a
// data key of their own, the email is found by a blind index instead of a
// decryption, and a value marked personal never reaches a log line.
//
// # Keys
//
// Two secrets come from the environment of player-service, each at least 32
// bytes, and must differ. A key of 32 bytes is derived from each by
// HKDF-SHA256 under a label of its own: the master key, which wraps the data
// keys, and the key of the blind index. Nothing else is derived from them.
//
// Every player has a data key: 32 random bytes, kept wrapped by the master
// key, never in the clear and never cached. Destroying the wrapped data key
// destroys every field it sealed (crypto-shredding). A backup of the database
// still holds the wrapped key, so the promise holds for backups only once
// the data keys live outside them: in a key store, which is out of this
// stage (DEC-100141).
//
// # Format
//
// A sealed field and a wrapped key are one byte of version, 1, a nonce of 12
// bytes and the AES-256-GCM ciphertext with its tag of 16 bytes. The
// additional data binds the bytes to their place: a wrapped key to its
// player, a field to its player and its name. Moved to another row or to
// another column, they no longer open.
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
	// keyLength is the length of every key: AES-256 and HMAC-SHA256.
	keyLength = 32
	// version is the first byte of a sealed field and of a wrapped key.
	version     = 1
	nonceLength = 12
	tagLength   = 16
	// Overhead is what sealing adds to a value: the version, the nonce and
	// the tag.
	Overhead = 1 + nonceLength + tagLength
	// WrappedKeyLength is the length of a wrapped data key.
	WrappedKeyLength = Overhead + keyLength
	// IndexLength is the length of a blind index.
	IndexLength = sha256.Size
)

// The labels of HKDF: one secret never yields the key of the other use.
const (
	masterLabel = "pocketbook/player/master-key/v1"
	indexLabel  = "pocketbook/player/blind-index/v1"
)

// ErrOpen is the error of a value that does not open: another key, another
// player or field, or changed bytes. It says nothing more, on purpose.
var ErrOpen = errors.New("pii: the value does not open with this key and place")

// Keys are the two keys of player-service, derived from its secrets.
type Keys struct {
	master cipher.AEAD
	index  []byte
}

// NewKeys derives the keys from the two secrets. A secret shorter than
// MinSecretLength, or the same secret twice, is refused: the names in the
// error are those of the variables the secrets come in.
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

// Wrap encrypts the data key of the player with the master key.
func (k *Keys) Wrap(playerID string, dataKey []byte) ([]byte, error) {
	if len(dataKey) != keyLength {
		return nil, fmt.Errorf("pii: a data key has %d bytes, not %d", keyLength, len(dataKey))
	}
	return seal(k.master, dataKey, []byte(playerID))
}

// Unwrap decrypts the data key of the player.
func (k *Keys) Unwrap(playerID string, wrapped []byte) ([]byte, error) {
	if len(wrapped) != WrappedKeyLength {
		return nil, ErrOpen
	}
	return open(k.master, wrapped, []byte(playerID))
}

// BlindIndex returns the blind index of an email in a brand: HMAC-SHA256 of
// the brand, a zero byte and the email without the spaces around it and in
// lower case. The same address written another way gets the same index; the
// same address in another brand another one.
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

// Seal encrypts a field of the player with its data key. The field name is
// bound to the ciphertext with the player.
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

// fieldData is the additional data of a field: the player, a zero byte and
// the name of the field. Neither holds a zero byte, so no two places share
// it.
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
