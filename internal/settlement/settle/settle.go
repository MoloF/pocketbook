// Package settle is settlement-service's domain: a version of a market's
// result, the accepted bets it settles and what a bet pays under an outcome,
// read from the events that carry them. It is the domain layer: it reaches
// no database, broker or network, and the scenarios in app run it inside
// their transactions.
//
// The rules are written in MEC-SETTLEMENT.
package settle

import (
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// ErrInvalid means that a message can never be processed: it cannot be
// read, or it asks for what the tables refuse. The consumer sends it to its
// topic's dead-letter topic.
var ErrInvalid = errors.New("settlement: a message that cannot be processed")

// ErrPayoutTooLarge means that a bet's payout has more than 18 digits before
// the point: no money column holds it, and no later attempt changes that.
// It is the bet that cannot be settled, not the result or the event that
// names it: the bet is left out, and the others are settled.
var ErrPayoutTooLarge = errors.New("settlement: the payout has more than 18 digits before the point")

// invalid is ErrInvalid with what makes the message unreadable.
func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// parseID reads an identifier: a UUID other than the zero one.
func parseID(s string) (id uuid.UUID, ok bool) {
	id, err := uuid.Parse(s)
	return id, err == nil && id != uuid.Nil
}
