package ledger

import "errors"

// The ledger's refusals. None comes from a failed SQL command, so the
// caller's transaction stays usable, and none moves money or leaves an
// operation behind. Tell them apart with errors.Is.
var (
	// ErrInsufficientFunds means the account to debit lacks the amount or
	// does not exist yet. It is not stored: the same call succeeds once the
	// money is there.
	ErrInsufficientFunds = errors.New("ledger: insufficient funds")

	// ErrKeyReused means the key holds another operation: another kind,
	// amount or pair of accounts. A settlement's key is bet and result
	// version, so a second outcome by the same version gets it too.
	ErrKeyReused = errors.New("ledger: the idempotency key was used for another operation")

	// ErrNotHeld means Release, Lose or Win named a bet with no hold of this
	// amount on this player's hold in this currency: never held, or held for
	// another amount, player or currency.
	ErrNotHeld = errors.New("ledger: the bet has no such hold")

	// ErrHoldClosed means the bet's money left the hold already by an
	// operation under another key: a release or the first settlement. A
	// settled bet is corrected with Resettle; a released one is never
	// settled.
	ErrHoldClosed = errors.New("ledger: the hold of the bet is closed")

	// ErrNotSettled means Resettle or Void named a bet with neither a loss
	// nor a win to correct.
	ErrNotSettled = errors.New("ledger: the bet has no settlement")
)
