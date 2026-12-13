// Package ticket signs and checks the tickets BFF gives a player for
// realtime-service: a ticket lets one WebSocket in for Lifetime after it was
// signed, as the player and the brand of the token it was issued for. A
// ticket with no player is the ticket of a guest of the brand, who signed
// in nowhere: it lets the line in and no personal event (DEC-100172).
//
// A ticket is three parts joined by dots: the version v1, the payload as
// base64url JSON and the HMAC-SHA256 of the first two parts under the key
// both services share (REALTIME_TICKET_KEY), also base64url. Both sides take
// the time from their caller, so a test sets the clock.
package ticket

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// Lifetime is how long a ticket is taken after it was signed.
	Lifetime = 30 * time.Second
	// MinKeyLength is the shortest key a Signer takes, in bytes: the length
	// of the hash of HMAC-SHA256.
	MinKeyLength = sha256.Size
	// maxLength bounds what Verify reads: a ticket is a few hundred bytes,
	// and the text comes from a client.
	maxLength = 1024
	version   = "v1"
)

var (
	// ErrInvalid means the text is not a ticket of this key: malformed, of
	// another version or with a signature that does not match.
	ErrInvalid = errors.New("ticket: invalid")
	// ErrExpired means the ticket was valid and its Lifetime is over.
	ErrExpired = errors.New("ticket: expired")
)

// Claims is what a ticket says.
type Claims struct {
	// PlayerID and BrandID are those of the token the ticket was issued
	// for; PlayerID is empty in the ticket of a guest.
	PlayerID string
	BrandID  string
	// Expires is when the ticket stops being taken.
	Expires time.Time
	// SessionExpires is when the token the ticket was issued for expires:
	// realtime-service ends the session then. A guest has no token: BFF
	// gives its session a lifetime of its own.
	SessionExpires time.Time
}

// Guest reports whether the ticket is that of a guest: no player, so no
// personal event.
func (c Claims) Guest() bool {
	return c.PlayerID == ""
}

// payload is the JSON of the second part. Times are Unix milliseconds.
type payload struct {
	PlayerID       string `json:"player_id"`
	BrandID        string `json:"brand_id"`
	Expires        int64  `json:"exp"`
	SessionExpires int64  `json:"session_exp"`
}

// Signer signs and checks tickets under one key.
type Signer struct {
	key []byte
}

// NewSigner returns a Signer of the key, which must be MinKeyLength bytes
// at least.
func NewSigner(key []byte) (*Signer, error) {
	if len(key) < MinKeyLength {
		return nil, fmt.Errorf("ticket: the key has %d bytes, want %d at least", len(key), MinKeyLength)
	}
	return &Signer{key: key}, nil
}

// Sign returns a ticket for the player and the brand, taken until now plus
// Lifetime. An empty player signs the ticket of a guest of the brand.
func (s *Signer) Sign(playerID, brandID string, sessionExpires, now time.Time) (string, error) {
	if brandID == "" {
		return "", errors.New("ticket: the brand is required")
	}
	body, err := json.Marshal(payload{
		PlayerID:       playerID,
		BrandID:        brandID,
		Expires:        now.Add(Lifetime).UnixMilli(),
		SessionExpires: sessionExpires.UnixMilli(),
	})
	if err != nil {
		return "", fmt.Errorf("ticket: %w", err)
	}
	signed := version + "." + base64.RawURLEncoding.EncodeToString(body)
	return signed + "." + base64.RawURLEncoding.EncodeToString(s.mac(signed)), nil
}

// Verify returns what the ticket says when it is a ticket of this key and
// now is before its expiry; else ErrInvalid or ErrExpired.
func (s *Signer) Verify(ticket string, now time.Time) (Claims, error) {
	if len(ticket) > maxLength {
		return Claims{}, ErrInvalid
	}
	parts := strings.Split(ticket, ".")
	if len(parts) != 3 || parts[0] != version {
		return Claims{}, ErrInvalid
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(signature, s.mac(parts[0]+"."+parts[1])) {
		return Claims{}, ErrInvalid
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrInvalid
	}
	var p payload
	if err := json.Unmarshal(body, &p); err != nil || p.BrandID == "" || p.Expires == 0 {
		return Claims{}, ErrInvalid
	}
	claims := Claims{
		PlayerID:       p.PlayerID,
		BrandID:        p.BrandID,
		Expires:        time.UnixMilli(p.Expires),
		SessionExpires: time.UnixMilli(p.SessionExpires),
	}
	if !now.Before(claims.Expires) {
		return Claims{}, ErrExpired
	}
	return claims, nil
}

func (s *Signer) mac(signed string) []byte {
	h := hmac.New(sha256.New, s.key)
	h.Write([]byte(signed))
	return h.Sum(nil)
}
