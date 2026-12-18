// Package typedids hands an id where an id of another kind is wanted, on
// purpose: a player's for a bet's, a brand's for a player's, a bet's for a
// ledger operation's, a Kafka event's for a bet's, a selection's for a
// market's and back, and a match's for a market's, then a bare UUID to each
// of the eight kinds. Then the money: a stake as the odds of MulTrunc, odds
// as an amount, an amount as money in its currency, and a string variable
// and a string literal as a currency; twenty uses in all. `make lint` builds
// the package and fails unless the compiler refuses all twenty. A type of
// pkg/ids turned into an alias of uuid.UUID takes the bare UUID, and the
// step fails.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package typedids

import (
	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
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

// SwappedInLine swaps the ids a line holds: a selection, its market and its
// match.
func SwappedInLine(s ids.SelectionID, mk ids.MarketID, mt ids.MatchID) {
	market(s)
	selection(mk)
	market(mt)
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

func amount(money.Amount)     {}
func inCurrency(money.Money)  {}
func currency(money.Currency) {}

// SwappedMoney multiplies a stake by a stake, and hands odds where an amount
// is wanted, an amount where money in its currency is, and a string, held
// or written, where a currency is.
func SwappedMoney(stake money.Amount, odds money.Odds, code string) {
	_, _ = stake.MulTrunc(stake)
	amount(odds)
	inCurrency(stake)
	currency(code)
	currency("EUR")
}
