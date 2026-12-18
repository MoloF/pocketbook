package grpcapi

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pagetoken"
)

// Deposit tops up the player's cash in a currency. A repeat with the same
// key gets the first request's answer; the same key with another amount or
// currency is FAILED_PRECONDITION, and a request while the first one with
// the key runs is ABORTED.
func (s *Server) Deposit(ctx context.Context, req *walletv1.DepositRequest) (*walletv1.DepositResponse, error) {
	brandID, playerID, err := parsePlayer(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	key, err := parseKey(req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	currency, err := s.parseCurrency(req.GetCurrency())
	if err != nil {
		return nil, err
	}
	amount, err := money.Parse(req.GetAmount())
	if err != nil || amount.Sign() <= 0 {
		return nil, invalid("amount %q is not a positive decimal number", req.GetAmount())
	}
	deposit, err := money.New(amount, currency)
	if err != nil {
		return nil, invalid("%v", err)
	}
	response, err := s.wallet.Deposit(ctx, app.DepositRequest{BrandID: brandID, PlayerID: playerID, Key: key, Money: deposit})
	if err != nil {
		return nil, s.failure(ctx, "Deposit", err)
	}
	return response, nil
}

// GetBalance returns the player's balance in the request's currency, or
// every balance it has when the request names none.
func (s *Server) GetBalance(ctx context.Context, req *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	brandID, playerID, err := parsePlayer(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	if req.GetCurrency() == "" {
		balances, err := s.wallet.Balances(ctx, brandID, playerID)
		if err != nil {
			return nil, s.failure(ctx, "GetBalance", err)
		}
		response := &walletv1.GetBalanceResponse{Balances: make([]*walletv1.Balance, len(balances))}
		for i, balance := range balances {
			response.Balances[i] = app.BalanceProto(balance)
		}
		return response, nil
	}
	currency, err := s.parseCurrency(req.GetCurrency())
	if err != nil {
		return nil, err
	}
	balance, err := s.wallet.Balance(ctx, brandID, playerID, currency)
	if err != nil {
		return nil, s.failure(ctx, "GetBalance", err)
	}
	return &walletv1.GetBalanceResponse{Balance: app.BalanceProto(balance), Balances: []*walletv1.Balance{app.BalanceProto(balance)}}, nil
}

// ListEntries returns the ledger's operations of a bet, or of a player, with
// their entries on the player's accounts, the newest first, a page at a time.
func (s *Server) ListEntries(ctx context.Context, req *walletv1.ListEntriesRequest) (*walletv1.ListEntriesResponse, error) {
	query, size, err := readEntriesQuery(req)
	if err != nil {
		return nil, err
	}
	operations, err := s.wallet.ListEntries(ctx, query)
	if err != nil {
		return nil, s.failure(ctx, "ListEntries", err)
	}
	response := &walletv1.ListEntriesResponse{}
	if len(operations) > int(size) {
		operations = operations[:size]
		response.NextPageToken = pagetoken.EncodeID(operations[len(operations)-1].ID.UUID)
	}
	for _, op := range operations {
		response.Operations = append(response.Operations, operationProto(op))
	}
	return response, nil
}

// readEntriesQuery reads which page of operations a ListEntries asks for and
// its size. The page reads one operation more than its size, to tell whether
// another follows.
func readEntriesQuery(req *walletv1.ListEntriesRequest) (app.EntriesQuery, int32, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return app.EntriesQuery{}, 0, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return app.EntriesQuery{}, 0, err
	}
	size, err := pageSizeOf(req.GetPageSize())
	if err != nil {
		return app.EntriesQuery{}, 0, err
	}
	query := app.EntriesQuery{BrandID: ids.BrandID{UUID: brandID}, Player: player, After: ids.OperationID{UUID: uuid.Max}, Limit: size + 1}
	if token := req.GetPageToken(); token != "" {
		id, err := pagetoken.DecodeID(token)
		if err != nil {
			return app.EntriesQuery{}, 0, invalid("page_token %q is not one ListEntries gave", token)
		}
		query.After = ids.OperationID{UUID: id}
	}
	switch {
	case req.GetBetId() != "":
		betID, err := parseID("bet_id", req.GetBetId())
		if err != nil {
			return app.EntriesQuery{}, 0, err
		}
		query.BetID = &ids.BetID{UUID: betID}
	case player == nil:
		return app.EntriesQuery{}, 0, invalid("bet_id or player_id is needed")
	}
	return query, size, nil
}

func operationProto(op ledger.OperationView) *walletv1.LedgerOperation {
	view := &walletv1.LedgerOperation{
		OperationId:   op.ID.String(),
		Kind:          op.Kind,
		CreatedAt:     timestamppb.New(op.CreatedAt),
		ResultVersion: op.ResultVersion,
		Manual:        op.Manual,
		Currency:      op.Currency.String(),
	}
	if op.BetID != nil {
		view.BetId = op.BetID.String()
	}
	for _, entry := range op.Entries {
		view.Entries = append(view.Entries, &walletv1.LedgerEntry{Account: entry.Account, Amount: entry.Amount.String()})
	}
	return view
}
