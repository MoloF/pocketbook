package app

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// publish writes PlayerUpdated, the whole state other services know of the
// player, into the outbox in tx. Its key is the player: the transactions
// that write it hold the player's row, so its events leave in order.
func (p *Players) publish(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, playerID ids.PlayerID, state profile.State, deleted bool) error {
	limit, err := profile.FormatLimit(state.DailyStake)
	if err != nil {
		return err
	}
	return outbox.Add(ctx, tx, outbox.Event{
		Topic: p.cfg.Topic,
		Key:   playerID.String(),
		Message: &playerv1.PlayerUpdated{
			Envelope: &commonv1.Envelope{
				EventId:       uuid.Must(uuid.NewV7()).String(),
				EntityVersion: state.Version,
				BrandId:       brandID.String(),
				OccurredAt:    timestamppb.New(time.Now()),
			},
			PlayerId: playerID.String(),
			Status:   StatusProto(state.Status),
			Currency: state.Currency.String(),
			Limits:   &playerv1.Limits{DailyStake: limit},
			Deleted:  deleted,
		},
	})
}

// StatusProto is a player's status as the contracts write it, in events and
// answers alike.
func StatusProto(status profile.Status) playerv1.PlayerStatus {
	if status == profile.StatusBlocked {
		return playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED
	}
	return playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE
}
