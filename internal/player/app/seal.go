package app

import (
	"crypto/sha256"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The names a field is sealed under: they bind a ciphertext to its column,
// so one moved to another column does not open.
const (
	fieldFullName = "full_name"
	fieldEmail    = "email"
	fieldDocument = "document_number"
)

// sealedRegistration is a registration ready for the table: the fields
// sealed by a new data key, the key wrapped, the email's blind index and
// the hash of the sign-up's key.
type sealedRegistration struct {
	player  store.NewPlayer
	wrapped []byte
	index   []byte
}

// sealRegistration seals what a registration writes. Its errors are the
// service's own.
func (p *Players) sealRegistration(r Registration) (sealedRegistration, error) {
	player := r.PlayerID.String()
	dataKey, err := pii.NewDataKey()
	if err != nil {
		return sealedRegistration{}, err
	}
	wrapped, err := p.keys.Wrap(player, dataKey)
	if err != nil {
		return sealedRegistration{}, err
	}
	fullName, err := pii.Seal(dataKey, player, fieldFullName, []byte(r.FullName.Reveal()))
	if err != nil {
		return sealedRegistration{}, err
	}
	email, err := pii.Seal(dataKey, player, fieldEmail, []byte(r.Email.Reveal()))
	if err != nil {
		return sealedRegistration{}, err
	}
	keyHash := sha256.Sum256([]byte(r.Key))
	return sealedRegistration{
		player: store.NewPlayer{
			PlayerID: r.PlayerID, BrandID: r.BrandID, Currency: r.Currency, FullName: fullName, Email: email, KeyHash: keyHash[:],
		},
		wrapped: wrapped,
		index:   p.keys.BlindIndex(r.BrandID.String(), r.Email.Reveal()),
	}, nil
}

// openSealed opens a player read with its journal row, after the
// connection is given back. Its errors are the service's own.
func (p *Players) openSealed(playerID ids.PlayerID, sealed store.Sealed) (profile.Player, error) {
	player := playerID.String()
	dataKey, err := p.keys.Unwrap(player, sealed.Wrapped)
	if err != nil {
		return profile.Player{}, err
	}
	fullName, err := p.open(dataKey, player, fieldFullName, sealed.FullName)
	if err != nil {
		return profile.Player{}, err
	}
	email, err := p.open(dataKey, player, fieldEmail, sealed.Email)
	if err != nil {
		return profile.Player{}, err
	}
	return profile.Player{
		ID:         playerID,
		FullName:   pii.String(fullName),
		Email:      pii.String(email),
		Status:     sealed.Status,
		Currency:   sealed.Currency,
		DailyStake: sealed.DailyStake,
		KYC:        sealed.KYC,
	}, nil
}

// sealDocument seals a KYC document by the player's wrapped data key. Its
// errors are the service's own.
func (p *Players) sealDocument(playerID ids.PlayerID, wrapped []byte, document pii.String) ([]byte, error) {
	player := playerID.String()
	dataKey, err := p.keys.Unwrap(player, wrapped)
	if err != nil {
		return nil, err
	}
	return pii.Seal(dataKey, player, fieldDocument, []byte(document.Reveal()))
}
