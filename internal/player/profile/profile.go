// Package profile is player-service's domain: a player's personal fields and
// their limits, its status and KYC, the state other services know, the link
// to its login and the journal of reads. It is the domain layer: it reaches
// no database, broker or network, and a personal value travels as a
// pii.String, which prints a mask.
//
// The rules are written in DOM-PLAYER and MEC-PII.
package profile

import (
	"time"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// Status is a player's status as player.players.status keeps it: text, with
// the values listed here. The service never sets StatusBlocked: the contract
// has no method that blocks.
type Status string

// The statuses of a player.
const (
	StatusActive  Status = "active"
	StatusBlocked Status = "blocked"
)

// KYC is a player's KYC status as player.players.kyc_status keeps it.
type KYC string

// The KYC statuses. KYC is a stub: a submitted document is kept, never
// checked.
const (
	KYCNotSubmitted KYC = "not_submitted"
	KYCSubmitted    KYC = "submitted"
)

// Player is a live player as its owner reads it: the personal fields opened,
// the rest as the row keeps it.
type Player struct {
	ID       ids.PlayerID
	FullName pii.String
	Email    pii.String
	Status   Status
	Currency money.Currency
	// DailyStake is the daily limit as decimal text, empty for none.
	DailyStake string
	KYC        KYC
}

// Summary is a player as the staff lists it: nothing personal.
type Summary struct {
	ID         ids.PlayerID
	Status     Status
	Currency   money.Currency
	KYC        KYC
	DailyStake string
	CreatedAt  time.Time
}

// State is what other services know of a player, which PlayerUpdated
// carries: no personal data. A tombstone of a player that never registered
// has no currency.
type State struct {
	Status     Status
	Currency   money.Currency
	DailyStake string
	Version    int64
}

// Login links a player to its user at the identity provider. It is not
// personal data, and it outlives the erasure: BFF removes the user by it.
type Login struct {
	Issuer string
	UserID string
}

// FormatLimit writes a daily limit the way the contracts write an amount:
// 150, not the table's 150.000000000000000000. Empty stays empty.
func FormatLimit(text string) (string, error) {
	if text == "" {
		return "", nil
	}
	amount, err := money.Parse(text)
	if err != nil {
		return "", err
	}
	return amount.String(), nil
}
