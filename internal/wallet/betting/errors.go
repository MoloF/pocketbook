package betting

import (
	"errors"
	"fmt"

	"github.com/MoloF/pocketbook/pkg/money"
)

// The refusals of the operations on a bet or a brand. The transport turns
// each into its own answer; none of them leaves anything written.
var (
	// ErrNoSuchBet means that the brand, or the player when one is named,
	// has no bet with the id.
	ErrNoSuchBet = errors.New("no such bet")
	// ErrBetVoided means that a voided bet was to be settled by hand.
	ErrBetVoided = errors.New("the bet is voided")
	// ErrSettledByHandElse means that a bet settled by hand was to be settled
	// by hand with another outcome.
	ErrSettledByHandElse = errors.New("the bet is settled by hand with another outcome")
	// ErrStaleVersion means that a brand's settings have another version
	// than the one the change was made from.
	ErrStaleVersion = errors.New("the settings of the brand have another version")
	// ErrDomainTaken means that another brand has the domain.
	ErrDomainTaken = errors.New("another brand has this domain")
	// ErrNoSuchBrand means that no brand with settings has the domain.
	ErrNoSuchBrand = errors.New("no brand has this domain")
)

// ArgumentError is a request the rules cannot take as it is, such as a
// currency the brand has not enabled. It is not a refusal: the transaction
// rolls back and nothing of the request is stored.
type ArgumentError struct {
	Reason string
}

// Error returns the reason, which the answer carries to the client.
func (e *ArgumentError) Error() string {
	return e.Reason
}

// Take checks an amount in the currency of a brand with settings: the brand
// must have enabled the currency, and the amount must have no more digits
// after the point than the currency has.
func (c BrandCurrency) Take(amount money.Amount) error {
	if !c.Enabled {
		return &ArgumentError{Reason: fmt.Sprintf("currency %q is not enabled for the brand", c.Currency)}
	}
	if amount.Places() > int(c.Decimals) {
		return &ArgumentError{Reason: fmt.Sprintf("the amount has more than %d digits after the point, the decimals of %s", c.Decimals, c.Currency)}
	}
	return nil
}
