package app

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// A registration is sealed under the player's id as text and indexed under
// the brand's: a row written before opens, and an email registered before is
// found, only while that text stays the same.
func TestSealRegistration(t *testing.T) {
	const player = "0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c03"
	keys, err := pii.NewKeys([]byte(strings.Repeat("m", 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	p := &Players{keys: keys, open: pii.Open}
	usd, err := money.ParseCurrency("USD")
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{
		BrandID:  ids.BrandID{UUID: uuid.MustParse("0190f5c3-6a7e-7cc1-8d4b-3f2a1e0b9c02")},
		PlayerID: ids.PlayerID{UUID: uuid.MustParse(player)},
		FullName: "Ada Brennan",
		Email:    "Ada@Example.test",
		Currency: usd,
		Key:      "sign-up",
	}

	sealed, err := p.sealRegistration(r)
	if err != nil {
		t.Fatal(err)
	}
	// HMAC-SHA256 under the index key over the brand's id, a zero byte and
	// the normalized email.
	const wantIndex = "f7d50471c56aea6c019cce335b6973954c562637e79df02b58afa9e32c77ff21"
	if got := hex.EncodeToString(sealed.index); got != wantIndex {
		t.Errorf("the email's blind index = %s, want %s", got, wantIndex)
	}
	dataKey, err := keys.Unwrap(player, sealed.wrapped)
	if err != nil {
		t.Fatalf("the data key does not unwrap under the player's id: %v", err)
	}
	fields := []struct {
		name   string
		sealed []byte
		want   string
	}{
		{name: fieldFullName, sealed: sealed.player.FullName, want: "Ada Brennan"},
		{name: fieldEmail, sealed: sealed.player.Email, want: "Ada@Example.test"},
	}
	for _, f := range fields {
		if got, err := pii.Open(dataKey, player, f.name, f.sealed); err != nil || string(got) != f.want {
			t.Errorf("%s opens under the player's id as %q, %v; want %q", f.name, got, err, f.want)
		}
	}

	opened, err := p.openSealed(r.PlayerID, store.Sealed{Wrapped: sealed.wrapped, FullName: sealed.player.FullName, Email: sealed.player.Email})
	if err != nil || opened.ID != r.PlayerID || opened.FullName.Reveal() != "Ada Brennan" || opened.Email.Reveal() != "Ada@Example.test" {
		t.Errorf("openSealed = %v %v, %v; want the player's fields", opened.ID, opened, err)
	}
}
