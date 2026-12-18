package store

import (
	"context"

	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
)

// RecordAccess writes a journal row; the table refuses a purpose that is not
// its role's.
func RecordAccess(ctx context.Context, db DB, access profile.Access) error {
	return queries.InsertAudit(ctx, db, playerdb.InsertAuditParams{
		PlayerID:  access.PlayerID.UUID,
		ActorID:   access.ActorID,
		ActorRole: access.Role,
		Purpose:   access.Purpose,
		TraceID:   access.TraceID,
	})
}
