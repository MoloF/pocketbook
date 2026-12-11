package betting

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// playerStatus is the status of a player as bet.player_projection keeps it.
// Only an active player bets.
type playerStatus string

const (
	playerActive  playerStatus = "active"
	playerBlocked playerStatus = "blocked"
	// playerUnknown is a status the event did not set.
	playerUnknown playerStatus = "unspecified"
)

func playerStatusOf(s playerv1.PlayerStatus) playerStatus {
	switch s {
	case playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE:
		return playerActive
	case playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED:
		return playerBlocked
	default:
		return playerUnknown
	}
}

// maxCurrencyLength is the width of the currency columns, varchar(8).
const maxCurrencyLength = 8

// ErrInvalidPlayer means that an event of player.events is not a state of a
// player the projection can keep: it will never be one. The consumer sends
// it to the dead-letter topic.
var ErrInvalidPlayer = errors.New("betting: not a state of a player")

// ApplyPlayer applies the state of a player to bet.player_projection, only
// over an older version: applied is false when the projection has this
// version or a newer one. db is the pool of the background work; the
// statement stands alone, and needs no inbox (MEC-PROJECTIONS).
func ApplyPlayer(ctx context.Context, db betdb.DBTX, event *playerv1.PlayerUpdated) (applied bool, err error) {
	params, err := readPlayer(event)
	if err != nil {
		return false, err
	}
	changed, err := betdb.New().ApplyPlayer(ctx, db, params)
	if err != nil {
		return false, fmt.Errorf("betting: apply the player %s: %w", params.PlayerID, err)
	}
	return changed == 1, nil
}

func readPlayer(event *playerv1.PlayerUpdated) (betdb.ApplyPlayerParams, error) {
	playerID, err := uuid.Parse(event.GetPlayerId())
	if err != nil || playerID == uuid.Nil {
		return betdb.ApplyPlayerParams{}, fmt.Errorf("%w: player_id %q is not a UUID", ErrInvalidPlayer, event.GetPlayerId())
	}
	brandID, err := uuid.Parse(event.GetEnvelope().GetBrandId())
	if err != nil || brandID == uuid.Nil {
		return betdb.ApplyPlayerParams{}, fmt.Errorf("%w: the player %s has brand_id %q, not a UUID", ErrInvalidPlayer, playerID, event.GetEnvelope().GetBrandId())
	}
	version := event.GetEnvelope().GetEntityVersion()
	if version < 1 {
		return betdb.ApplyPlayerParams{}, fmt.Errorf("%w: the player %s has version %d, versions start at 1", ErrInvalidPlayer, playerID, version)
	}
	currency := event.GetCurrency()
	if len(currency) > maxCurrencyLength || !storable(currency) {
		return betdb.ApplyPlayerParams{}, fmt.Errorf("%w: the player %s has the currency %q", ErrInvalidPlayer, playerID, currency)
	}
	params := betdb.ApplyPlayerParams{
		PlayerID: playerID,
		BrandID:  brandID,
		Status:   string(playerStatusOf(event.GetStatus())),
		Currency: currency,
		Version:  version,
		Deleted:  event.GetDeleted(),
	}
	// An empty limit is no limit; a limit of zero is written "0".
	if limit := event.GetLimits().GetDailyStake(); limit != "" {
		dailyStake, err := money.Parse(limit)
		if err != nil || dailyStake.Sign() < 0 {
			return betdb.ApplyPlayerParams{}, fmt.Errorf("%w: the player %s has the daily limit %q", ErrInvalidPlayer, playerID, limit)
		}
		params.Limited, params.DailyStake = true, dailyStake
	}
	return params, nil
}
