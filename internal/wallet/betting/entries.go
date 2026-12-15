package betting

import (
	"context"
	"encoding/base64"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
)

// ListEntries returns the operations of the ledger of a bet, or of a player,
// with their entries on the accounts of the player, the newest first, a page
// at a time (DEC-100169). With bet_id the bet must be one of the brand, and
// of player_id when that is named: a player reads the entries of its own
// bets, a member of staff those of any bet of its brand. Without bet_id the
// operations are those of player_id in the brand, which only a member of
// staff asks for: the BFF decides who may.
func (s *Server) ListEntries(ctx context.Context, req *walletv1.ListEntriesRequest) (*walletv1.ListEntriesResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	size := req.GetPageSize()
	switch {
	case size < 0:
		return nil, invalid("page_size %d is negative", size)
	case size == 0:
		size = defaultPageSize
	case size > maxPageSize:
		size = maxPageSize
	}
	after := uuid.Max
	if token := req.GetPageToken(); token != "" {
		decoded, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			return nil, invalid("page_token %q is not one ListEntries gave", token)
		}
		if after, err = uuid.ParseBytes(decoded); err != nil {
			return nil, invalid("page_token %q is not one ListEntries gave", token)
		}
	}

	params := ledger.OperationsParams{BrandID: brandID, After: after, Limit: size + 1}
	switch {
	case req.GetBetId() != "":
		betID, err := parseID("bet_id", req.GetBetId())
		if err != nil {
			return nil, err
		}
		bet, err := betdb.New().GetBet(ctx, s.pool, betdb.GetBetParams{ID: betID, BrandID: brandID, PlayerID: player})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "no such bet")
		}
		if err != nil {
			return nil, s.internal(ctx, "ListEntries", err)
		}
		params.PlayerID, params.BetID = bet.PlayerID, uuid.NullUUID{UUID: betID, Valid: true}
	case player.Valid:
		params.PlayerID = player.UUID
	default:
		return nil, invalid("bet_id or player_id is needed")
	}

	operations, err := ledger.Operations(ctx, s.pool, params)
	if errors.Is(err, ledger.ErrNotAPlayer) {
		return nil, invalid("player_id %s is no player", params.PlayerID)
	}
	if err != nil {
		return nil, s.internal(ctx, "ListEntries", err)
	}
	response := &walletv1.ListEntriesResponse{}
	if len(operations) > int(size) {
		operations = operations[:size]
		response.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(operations[len(operations)-1].ID.String()))
	}
	for _, op := range operations {
		view := &walletv1.LedgerOperation{
			OperationId:   op.ID.String(),
			Kind:          op.Kind,
			CreatedAt:     timestamppb.New(op.CreatedAt),
			ResultVersion: op.ResultVersion,
			Manual:        op.Manual,
			Currency:      op.Currency,
		}
		if op.BetID.Valid {
			view.BetId = op.BetID.UUID.String()
		}
		for _, entry := range op.Entries {
			view.Entries = append(view.Entries, &walletv1.LedgerEntry{Account: entry.Account, Amount: entry.Amount.String()})
		}
		response.Operations = append(response.Operations, view)
	}
	return response, nil
}
