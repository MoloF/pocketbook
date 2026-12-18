// Package typedids hands an id where an id of another kind is wanted, on
// purpose: a player's for a bet's, a brand's for a player's, a bet's for a
// ledger operation's and a Kafka event's for a bet's, then a bare UUID to
// each of the eight kinds, twelve uses in all. `make lint` builds the
// package and fails unless the compiler refuses all twelve. A type of
// pkg/ids turned into an alias of uuid.UUID takes the bare UUID, and the
// step fails.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package typedids

import (
	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/pkg/ids"
)

func brand(ids.BrandID)         {}
func player(ids.PlayerID)       {}
func bet(ids.BetID)             {}
func selection(ids.SelectionID) {}
func market(ids.MarketID)       {}
func match(ids.MatchID)         {}
func operation(ids.OperationID) {}
func event(ids.EventID)         {}

// Swapped passes each id to a function that takes another kind.
func Swapped(p ids.PlayerID, b ids.BrandID, bt ids.BetID, e ids.EventID) {
	bet(p)
	player(b)
	operation(bt)
	bet(e)
}

// Bare passes a bare UUID to a function of each kind.
func Bare(raw uuid.UUID) {
	brand(raw)
	player(raw)
	bet(raw)
	selection(raw)
	market(raw)
	match(raw)
	operation(raw)
	event(raw)
}
