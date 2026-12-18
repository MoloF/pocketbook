package betting

import (
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Brand is a brand's settings: what its site shows, and the currencies its
// bets and deposits are checked against. A brand without settings runs on
// the configuration's currencies and bounds, at version 0.
type Brand struct {
	ID               ids.BrandID
	Name             string
	Domain           string
	Region           string
	Locale           string
	Theme            string
	Operator         string
	License          string
	AcceptHigherOdds bool
	// Version grows by one with every change. A change names the version it
	// was made from, so two editors cannot overwrite each other unseen.
	Version    int64
	Currencies []BrandCurrency
}

// BrandCurrency is a currency of a brand's settings.
type BrandCurrency struct {
	Currency money.Currency
	// Decimals is how many digits after the point an amount may have.
	Decimals  int32
	StakeMin  money.Amount
	StakeMax  money.Amount
	Enabled   bool
	IsDefault bool
}
