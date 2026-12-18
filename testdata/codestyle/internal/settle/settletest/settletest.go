// Package settletest builds bets for the tests of settle: a test package,
// held to the rule as any other, so its exported UUID is rejected.
package settletest

import "github.com/google/uuid"

// NewBet returns the id of a new bet.
func NewBet() uuid.UUID { return uuid.New() }
