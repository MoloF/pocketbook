package betting

import (
	"errors"
	"fmt"

	"github.com/google/uuid"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// PlayerStatus is a player's status as bet.player_projection keeps it.
type PlayerStatus string

// The statuses of a player. Only an active player bets.
const (
	PlayerStatusActive  PlayerStatus = "active"
	PlayerStatusBlocked PlayerStatus = "blocked"
	// PlayerStatusUnknown is a status the event did not set.
	PlayerStatusUnknown PlayerStatus = "unspecified"
)

// Player is the copy of a player's state that bets are checked against,
// kept from player.events.
type Player struct {
	ID      ids.PlayerID
	BrandID ids.BrandID
	Status  PlayerStatus
	// Currency is the player's active currency, none when the event has
	// none.
	Currency money.Currency
	Version  int64
	Deleted  bool
	// Limited tells whether DailyStake bounds what the player stakes in a
	// currency in a UTC day. An empty limit is no limit; zero is a limit.
	Limited    bool
	DailyStake money.Amount
}

// MayBet reports whether the player may bet in the brand: an active player
// of that brand who is not deleted.
func (p Player) MayBet(brandID ids.BrandID) bool {
	return !p.Deleted && p.Status == PlayerStatusActive && p.BrandID == brandID
}

// OverDailyLimit reports whether the stake, on top of what the player has
// staked today, passes the daily limit.
func (p Player) OverDailyLimit(stakedToday, stake money.Amount) bool {
	return p.Limited && stakedToday.Add(stake).Cmp(p.DailyStake) > 0
}

// ErrInvalidPlayer means that an event of player.events is not a player's
// state the copy can keep, and never will be: the consumer sends it to the
// dead-letter topic.
var ErrInvalidPlayer = errors.New("betting: not a state of a player")

// ReadPlayer reads a player's state from its event.
func ReadPlayer(event *playerv1.PlayerUpdated) (Player, error) {
	playerID, err := uuid.Parse(event.GetPlayerId())
	if err != nil || playerID == uuid.Nil {
		return Player{}, fmt.Errorf("%w: player_id %q is not a UUID", ErrInvalidPlayer, event.GetPlayerId())
	}
	brandID, err := uuid.Parse(event.GetEnvelope().GetBrandId())
	if err != nil || brandID == uuid.Nil {
		return Player{}, fmt.Errorf("%w: the player %s has brand_id %q, not a UUID", ErrInvalidPlayer, playerID, event.GetEnvelope().GetBrandId())
	}
	version := event.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return Player{}, fmt.Errorf("%w: the player %s has version %d, versions start at 1", ErrInvalidPlayer, playerID, version)
	}
	player := Player{
		ID:      ids.PlayerID{UUID: playerID},
		BrandID: ids.BrandID{UUID: brandID},
		Status:  playerStatusOf(event.GetStatus()),
		Version: version,
		Deleted: event.GetDeleted(),
	}
	// A player erased before it registered has no currency.
	if code := event.GetCurrency(); code != "" {
		if player.Currency, err = money.ParseCurrency(code); err != nil {
			return Player{}, fmt.Errorf("%w: the player %s has the currency %q", ErrInvalidPlayer, playerID, code)
		}
	}
	if limit := event.GetLimits().GetDailyStake(); limit != "" {
		dailyStake, err := money.Parse(limit)
		if err != nil || dailyStake.Sign() < 0 {
			return Player{}, fmt.Errorf("%w: the player %s has the daily limit %q", ErrInvalidPlayer, playerID, limit)
		}
		player.Limited, player.DailyStake = true, dailyStake
	}
	return player, nil
}

func playerStatusOf(s playerv1.PlayerStatus) PlayerStatus {
	switch s {
	case playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE:
		return PlayerStatusActive
	case playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED:
		return PlayerStatusBlocked
	default:
		return PlayerStatusUnknown
	}
}
