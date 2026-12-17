// Package ticket signs and checks the tickets BFF hands out for
// realtime-service: a ticket admits one WebSocket for Lifetime, on behalf
// of the player and brand whose token it was issued for. A ticket without a
// player is a brand guest's: it opens the line and no personal event.
//
// A ticket is v1.<payload>.<signature>: base64url JSON and its HMAC-SHA256
// under the key both services share. Both sides take the time from the
// caller, so a test sets the clock.
//
// Shared package (MEC-PACKAGES, MEC-REALTIME).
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
	// Lifetime is how long a ticket is accepted after signing.
	Lifetime = 30 * time.Second
	// MinKeyLength is the shortest key a Signer takes, in bytes: the
	// HMAC-SHA256 output size.
	MinKeyLength = sha256.Size
	// maxLength bounds what Verify reads: a ticket is a few hundred bytes,
	// and the text comes from a client.
	maxLength = 1024
	version   = "v1"
)

var (
	// ErrInvalid means the text is not a ticket under this key: malformed,
	// another version or a signature that does not match.
	ErrInvalid = errors.New("ticket: invalid")
	// ErrExpired means the ticket was valid and its Lifetime is over.
	ErrExpired = errors.New("ticket: expired")
)

// Claims is what a ticket says.
type Claims struct {
	// PlayerID and BrandID come from the token the ticket was issued for;
	// a guest's ticket has no PlayerID.
	PlayerID string
	BrandID  string
	// Expires is when the ticket stops being accepted.
	Expires time.Time
	// SessionExpires is when the ticket's token expires, and
	// realtime-service ends the session with it. A guest has no token, so
	// BFF picks the guest session's lifetime.
	SessionExpires time.Time
}

// Guest reports whether the ticket is a guest's: no player, so no personal
// event.
func (c Claims) Guest() bool {
	return c.PlayerID == ""
}

// payload is the second part's JSON. Times are Unix milliseconds.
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

// NewSigner returns a Signer for key, which must be at least MinKeyLength
// bytes.
func NewSigner(key []byte) (*Signer, error) {
	if len(key) < MinKeyLength {
		return nil, fmt.Errorf("ticket: the key has %d bytes, want %d at least", len(key), MinKeyLength)
	}
	return &Signer{key: key}, nil
}

// Sign returns a ticket for the player and brand, accepted until now plus
// Lifetime. An empty player signs a ticket for the brand's guest.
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

// Verify returns the ticket's claims when the ticket is signed under this
// key and now is before its expiry; else ErrInvalid or ErrExpired.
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
