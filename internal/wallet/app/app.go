// Package app runs wallet-service's operations, one function each. An
// operation that writes more than one statement is one transaction
// (pgx.BeginFunc) over the store, the ledger, the outbox, the inbox and the
// idempotency keys; a player's state is a single statement. It is the
// scenario layer: the transport hands it read requests and events, and the
// domain rules come from betting and ledger.
//
// The operations are written in MEC-BET-PLACEMENT, MEC-BET-STATUS, MEC-SETTLEMENT and MEC-IDEMPOTENCY.
package app

import (
	"errors"
	"fmt"
	"slices"

	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Config is what the bets and deposits are checked by.
type Config struct {
	// Currencies are the currencies the service takes; a request in another
	// one is refused before anything is read.
	Currencies []money.Currency
	// StakeMin and StakeMax bound a stake for a brand without settings: the
	// same numbers in every currency.
	StakeMin money.Amount
	StakeMax money.Amount
	// Keys are PlaceBet's and Deposit's idempotency keys: how long they live
	// and how long a request waits for another one with the same key.
	Keys   idem.Config
	Topics Topics
}

// Topics are where the bet and balance events go.
type Topics struct {
	Bets   string
	Wallet string
}

// DefaultTopics returns the stand's topics.
func DefaultTopics() Topics {
	return Topics{Bets: "bet.events", Wallet: "wallet.events"}
}

// errCurrencies is the rule a currency of the configuration breaks.
var errCurrencies = fmt.Errorf("currencies: each is 1 to %d bytes of text", money.MaxCurrencyBytes)

// ParseCurrencies reads the codes of the currencies the service takes.
func ParseCurrencies(codes []string) ([]money.Currency, error) {
	currencies := make([]money.Currency, len(codes))
	for i, code := range codes {
		currency, err := money.ParseCurrency(code)
		if err != nil {
			return nil, errCurrencies
		}
		currencies[i] = currency
	}
	return currencies, nil
}

// Validate checks what the types of the fields do not.
func (c Config) Validate() error {
	switch {
	case len(c.Currencies) == 0:
		return errors.New("currencies: at least one is needed")
	case slices.ContainsFunc(c.Currencies, money.Currency.IsZero):
		return errCurrencies
	case c.StakeMin.Sign() <= 0:
		return errors.New("stake min: must be positive")
	case c.StakeMax.Cmp(c.StakeMin) < 0:
		return errors.New("stake max: must not be below the min")
	case c.Topics.Bets == "" || c.Topics.Wallet == "":
		return errors.New("topics: the topic of the bets and of the balances are needed")
	}
	return c.Keys.Validate()
}

// The answers PlaceBet and Deposit give instead of running, which the
// transport tells apart.
var (
	// ErrKeyReused means that the idempotency key was used for another
	// request, or that it did its work before and its row has run out and
	// was deleted: either way it is used up.
	ErrKeyReused = errors.New("the idempotency key was used for another request")
	// ErrKeyBusy means that a request with the same key is still running.
	ErrKeyBusy = errors.New("a request with this idempotency key is still running")
)

// errKeyUsedUp means that the key did its work before, a bet or a deposit,
// and its row has run out and was deleted. It ends the transaction; the
// caller is answered ErrKeyReused.
var errKeyUsedUp = errors.New("the idempotency key was used before, and its row has run out")

// keyError turns the errors of a keyed transaction into the answers the
// transport tells apart, and passes any other one on.
func keyError(err error) error {
	switch {
	case errors.Is(err, idem.ErrKeyReused), errors.Is(err, errKeyUsedUp):
		return ErrKeyReused
	case errors.Is(err, idem.ErrBusy):
		return ErrKeyBusy
	}
	return err
}
