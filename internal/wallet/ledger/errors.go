package ledger

import "errors"

// The refusals of the ledger. None of them comes from a failed SQL command,
// so the transaction of the caller stays usable after them, and none moves
// money or leaves an operation behind. Tell them apart with errors.Is.
var (
	// ErrInsufficientFunds means that the account to debit does not hold
	// the amount, or that the player has no such account yet.
	//
	// The refusal is not stored: it is not an operation. The same call made
	// again after the money arrived succeeds.
	ErrInsufficientFunds = errors.New("ledger: insufficient funds")

	// ErrKeyReused means that an operation with this idempotency key
	// exists and is another operation: of another kind, with another
	// amount or between other accounts. For a settlement the key is the
	// bet and the version of the result, so this is also the answer to a
	// second settlement of a bet by the same version with another outcome.
	ErrKeyReused = errors.New("ledger: the idempotency key was used for another operation")

	// ErrNotHeld means that Release, Lose or Win named a bet that has no
	// hold of this amount on the hold account of this player in this
	// currency: the bet was never held, or it was held for another amount,
	// for another player or in another currency. A bet is released and
	// settled in the currency it was held in, for the amount that was held.
	ErrNotHeld = errors.New("ledger: the bet has no such hold")

	// ErrHoldClosed means that the money held for the bet has left the
	// hold already, by an operation with another key: the hold was
	// released, or the bet has its first settlement. A settled bet is
	// corrected with Resettle, and a released one is not settled at all.
	ErrHoldClosed = errors.New("ledger: the hold of the bet is closed")

	// ErrNotSettled means that Resettle was called for a bet that has no
	// settlement to correct: neither Lose nor Win was posted for it.
	ErrNotSettled = errors.New("ledger: the bet has no settlement")
)
