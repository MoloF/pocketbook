package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/store"
)

// Players keeps the copy of the players that bets are checked against, from
// player.events.
type Players struct {
	pool *pgxpool.Pool
}

// NewPlayers returns the copy's keeper on the background's pool.
func NewPlayers(pool *pgxpool.Pool) *Players {
	return &Players{pool: pool}
}

// Apply applies the player's state over an older version only: applied is
// false when the copy has this version or a newer one. The statement stands
// alone and needs no inbox, since a repeated or late state changes nothing.
// An event that is no player's state is betting.ErrInvalidPlayer.
func (p *Players) Apply(ctx context.Context, event *playerv1.PlayerUpdated) (applied bool, err error) {
	player, err := betting.ReadPlayer(event)
	if err != nil {
		return false, err
	}
	applied, err = store.ApplyPlayer(ctx, p.pool, player)
	if err != nil {
		// The prefix is older than this package and stays: logs carry it.
		return false, fmt.Errorf("betting: apply the player %s: %w", player.ID, err)
	}
	return applied, nil
}
