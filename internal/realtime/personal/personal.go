// Package personal is what realtime-service shows a player of their own: a
// bet's status and a balance, read from the events wallet-service writes, and
// whom each is for. An event is a hint to read the state again through BFF,
// not a record to keep. It is the domain layer: it reaches no broker or
// network; the events transport hands it what it decoded, and the hub
// delivers what it returns.
//
// The rules are written in MEC-REALTIME.
package personal

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// Player is whom a personal event is for: the player and the brand of a
// connection's ticket. A guest has no player and gets no personal event.
type Player struct {
	ID, Brand string
}

// Guest reports whether p is a guest.
func (p Player) Guest() bool {
	return p.ID == ""
}

// Bet is a bet's status as its player sees it.
type Bet struct {
	Kind   string `json:"kind"`
	BetID  string `json:"bet_id"`
	Status string `json:"status"`
}

// Balance is a balance as its player sees it.
type Balance struct {
	Kind      string `json:"kind"`
	Currency  string `json:"currency"`
	Available string `json:"available"`
	Held      string `json:"held"`
	Version   int64  `json:"version"`
}

// addressed is what every personal event has: its envelope, with the brand,
// and its player.
type addressed interface {
	GetEnvelope() *commonv1.Envelope
	GetPlayerId() string
}

// Read reads a decoded event into whom it is for and what that player is
// shown, a Bet or a Balance. An error says what the event misses and never
// quotes an amount.
func Read(event proto.Message) (Player, any, error) {
	named, ok := event.(addressed)
	if !ok {
		return Player{}, nil, fmt.Errorf("no personal event: %T", event)
	}
	to := Player{ID: named.GetPlayerId(), Brand: named.GetEnvelope().GetBrandId()}
	if to.ID == "" || to.Brand == "" {
		return Player{}, nil, errors.New("the event names no player or no brand")
	}
	shown, err := show(event)
	if err != nil {
		return Player{}, nil, err
	}
	return to, shown, nil
}

func show(event proto.Message) (any, error) {
	switch e := event.(type) {
	case *betv1.BetAccepted:
		return bet(e.GetBetId(), "accepted")
	case *betv1.BetSettlementApplied:
		return bet(e.GetBetId(), "settled")
	case *betv1.BetVoided:
		return bet(e.GetBetId(), "voided")
	case *walletv1.BalanceChanged:
		if e.GetCurrency() == "" || e.GetEnvelope().GetEntityVersion() < 1 {
			return nil, errors.New("the balance has no currency or no version")
		}
		return Balance{
			Kind: "balance", Currency: e.GetCurrency(), Available: e.GetAvailable(), Held: e.GetHeld(),
			Version: e.GetEnvelope().GetEntityVersion(),
		}, nil
	}
	return nil, fmt.Errorf("no personal event: %T", event)
}

func bet(id, status string) (any, error) {
	if id == "" {
		return nil, errors.New("the event names no bet")
	}
	return Bet{Kind: "bet", BetID: id, Status: status}, nil
}
