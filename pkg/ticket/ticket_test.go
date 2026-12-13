package ticket

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

var (
	testKey  = []byte("0123456789abcdef0123456789abcdef")
	otherKey = []byte("fedcba9876543210fedcba9876543210")
)

func newSigner(t *testing.T, key []byte) *Signer {
	t.Helper()
	s, err := NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// RM-0007 AC-03: a ticket is signed and lives 30 seconds. The clock is the
// test's: the ticket is taken 29.999 s after it was signed and not at 30 s;
// a changed payload, another key and a cut signature are refused.
func TestATicketIsSignedAndLivesThirtySeconds(t *testing.T) {
	signer := newSigner(t, testKey)
	signed := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	session := signed.Add(5 * time.Minute)
	ticket, err := signer.Sign("player-1", "brand-a", session, signed)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(ticket, ".")
	forged, err := newSigner(t, otherKey).Sign("player-1", "brand-a", session, signed)
	if err != nil {
		t.Fatal(err)
	}
	otherPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"player_id":"player-2","brand_id":"brand-a","exp":` +
		"9999999999999" + `,"session_exp":0}`))

	tests := []struct {
		name    string
		ticket  string
		at      time.Time
		wantErr error
	}{
		{name: "at once", ticket: ticket, at: signed},
		{name: "29.999 s later", ticket: ticket, at: signed.Add(29999 * time.Millisecond)},
		{name: "30 s later", ticket: ticket, at: signed.Add(30 * time.Second), wantErr: ErrExpired},
		{name: "an hour later", ticket: ticket, at: signed.Add(time.Hour), wantErr: ErrExpired},
		{name: "a changed payload", ticket: parts[0] + "." + otherPayload + "." + parts[2], at: signed, wantErr: ErrInvalid},
		{name: "another key", ticket: forged, at: signed, wantErr: ErrInvalid},
		{name: "a cut signature", ticket: ticket[:len(ticket)-1], at: signed, wantErr: ErrInvalid},
		{name: "no signature", ticket: parts[0] + "." + parts[1] + ".", at: signed, wantErr: ErrInvalid},
		{name: "another version", ticket: "v2." + parts[1] + "." + parts[2], at: signed, wantErr: ErrInvalid},
		{name: "two parts", ticket: parts[0] + "." + parts[1], at: signed, wantErr: ErrInvalid},
		{name: "too long", ticket: ticket + strings.Repeat("A", maxLength), at: signed, wantErr: ErrInvalid},
		{name: "empty", ticket: "", at: signed, wantErr: ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claims, err := signer.Verify(tt.ticket, tt.at)
			if !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("Verify = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			want := Claims{PlayerID: "player-1", BrandID: "brand-a", Expires: signed.Add(Lifetime), SessionExpires: session}
			if claims.PlayerID != want.PlayerID || claims.BrandID != want.BrandID ||
				!claims.Expires.Equal(want.Expires) || !claims.SessionExpires.Equal(want.SessionExpires) {
				t.Errorf("Verify = %+v, want %+v", claims, want)
			}
		})
	}
}

func TestASignerWantsALongKeyAndABrand(t *testing.T) {
	if _, err := NewSigner(testKey[:MinKeyLength-1]); err == nil {
		t.Errorf("NewSigner took a key of %d bytes, want it refused", MinKeyLength-1)
	}
	signer := newSigner(t, testKey)
	for _, tt := range []struct{ player, brand string }{{"player-1", ""}, {"", ""}} {
		if _, err := signer.Sign(tt.player, tt.brand, time.Now(), time.Now()); err == nil {
			t.Errorf("Sign(%q, %q) = nil error, want a refusal", tt.player, tt.brand)
		}
	}
}

// DEC-100172: a ticket without a player is the ticket of a guest of its
// brand. It is signed and checked like any other, and says it is a guest's;
// the ticket of a player never does. A payload without a brand is refused
// even under the right key.
func TestATicketWithoutAPlayerIsAGuests(t *testing.T) {
	signer := newSigner(t, testKey)
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	guest, err := signer.Sign("", "brand-a", now.Add(30*time.Minute), now)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := signer.Verify(guest, now)
	if err != nil {
		t.Fatalf("Verify of the ticket of a guest = %v, want it taken", err)
	}
	if !claims.Guest() || claims.BrandID != "brand-a" || !claims.SessionExpires.Equal(now.Add(30*time.Minute)) {
		t.Errorf("Verify = %+v, guest %t; want a guest of brand-a whose session ends in 30 minutes", claims, claims.Guest())
	}
	player, err := signer.Sign("player-1", "brand-a", now.Add(time.Minute), now)
	if err != nil {
		t.Fatal(err)
	}
	if claims, err := signer.Verify(player, now); err != nil || claims.Guest() {
		t.Errorf("Verify of the ticket of a player = %+v, %v; want a player, not a guest", claims, err)
	}

	noBrand := "v1." + base64.RawURLEncoding.EncodeToString([]byte(`{"player_id":"","brand_id":"","exp":9999999999999,"session_exp":9999999999999}`))
	noBrand += "." + base64.RawURLEncoding.EncodeToString(signer.mac(noBrand))
	if _, err := signer.Verify(noBrand, now); !errors.Is(err, ErrInvalid) {
		t.Errorf("Verify of a signed ticket without a brand = %v, want ErrInvalid", err)
	}
}
