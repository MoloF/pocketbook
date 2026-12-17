package betting

import (
	"strings"
	"unicode/utf8"

	"github.com/MoloF/pocketbook/pkg/money"
)

// Refusal is the rule a bet broke. A refusal is an answer, stored under the
// request's key, not an error.
type Refusal string

// The refusals, in the order placement checks them; NotRefused is none.
const (
	NotRefused        Refusal = ""
	PlayerBlocked     Refusal = "PLAYER_BLOCKED"
	LimitExceeded     Refusal = "LIMIT_EXCEEDED"
	MarketSuspended   Refusal = "MARKET_SUSPENDED"
	LineStale         Refusal = "LINE_STALE"
	OddsChanged       Refusal = "ODDS_CHANGED"
	InsufficientFunds Refusal = "INSUFFICIENT_FUNDS"
)

// StakeBounds bound a stake in a currency, both ends included: the brand's
// own, or the configuration's for a brand without settings.
type StakeBounds struct {
	Min, Max money.Amount
}

// Allow reports whether the stake lies within the bounds.
func (b StakeBounds) Allow(stake money.Amount) bool {
	return stake.Cmp(b.Min) >= 0 && stake.Cmp(b.Max) <= 0
}

// MaxCurrencyLength is the width of the currency columns, varchar(8).
const MaxCurrencyLength = 8

// Storable reports whether PostgreSQL takes s as text: valid UTF-8 without
// a zero byte. Any other string fails the statement and aborts the
// transaction, where a bad argument must be refused before it.
func Storable(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}
