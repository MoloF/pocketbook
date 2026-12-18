// Package settle lies under internal/ and names a bare UUID in each place
// another package sees, which tools/codestyle rejects: ten times here, once
// in find.go, once in the test package settletest and once in settlemock,
// which mockgen generated. What only the package sees keeps its UUIDs, and
// so does the code sqlc generates, in settledb.
package settle

import "github.com/google/uuid"

// BetID is an id of its own, outside pkg/ids.
type BetID uuid.UUID

// Bet is a bet: two exported fields, an embedded UUID, which Go selects as
// Bet.UUID, and an unexported field.
type Bet struct {
	uuid.UUID
	PlayerID   uuid.UUID
	Selections map[uuid.UUID]string
	brandID    uuid.UUID
}

// Settler settles bets.
type Settler interface {
	Settle(betID uuid.UUID) error
	settled() []uuid.UUID
}

// Nobody is the id of no bet.
var Nobody uuid.UUID

// Placed counts the bets by their id: a var of the type its value spells
// out.
var Placed = map[uuid.UUID]int{}

// Settle settles a bet: a parameter and a result. Its body may hold a UUID.
func Settle(betID uuid.UUID) (uuid.NullUUID, error) {
	var settled uuid.UUID
	return uuid.NullUUID{UUID: settled, Valid: settled == betID}, nil
}

// Void voids the bet: a method of an exported type.
func (b *Bet) Void(by uuid.UUID) {}

// settler is unexported, and so is everything it declares.
type settler struct {
	BetID uuid.UUID
}

// Pay is a method of an unexported type.
func (s *settler) Pay(betID uuid.UUID) {}

func pay(betID uuid.UUID) uuid.UUID { return betID }
