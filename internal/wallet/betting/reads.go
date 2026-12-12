package betting

import (
	"context"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The size of a page of ListBets: what a request that names none gets, and
// the most any request gets.
const (
	defaultPageSize = 20
	maxPageSize     = 100
)

// The place the first page starts after: later than any bet.
var (
	firstPageAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
	firstPageID = uuid.Max
)

// GetBet returns a bet of the brand, of the player when the request names
// one: an empty player_id is the BFF acting for a member of staff.
func (s *Server) GetBet(ctx context.Context, req *walletv1.GetBetRequest) (*walletv1.GetBetResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	betID, err := parseID("bet_id", req.GetBetId())
	if err != nil {
		return nil, err
	}
	row, err := betdb.New().GetBet(ctx, s.pool, betdb.GetBetParams{ID: betID, BrandID: brandID, PlayerID: player})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "no such bet")
	}
	if err != nil {
		return nil, s.internal(ctx, "GetBet", err)
	}
	bet := betOf(row.ID, row.PlayerID, row.Currency, row.Stake, row.AcceptedAt, row.SettledAt, row.VoidedAt,
		Selection{ID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion})
	bet.Outcome, bet.Payout, bet.ResultVersion = Outcome(row.Outcome), row.Payout, row.ResultVersion
	return &walletv1.GetBetResponse{Bet: bet.proto()}, nil
}

// ListBets returns the bets of the player, or of the brand for a member of
// staff, the newest first, a page at a time.
func (s *Server) ListBets(ctx context.Context, req *walletv1.ListBetsRequest) (*walletv1.ListBetsResponse, error) {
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
	afterAt, afterID, err := readPageToken(req.GetPageToken())
	if err != nil {
		return nil, err
	}

	// One more than the page: whether there is a next page.
	var bets []Bet
	queries := betdb.New()
	if player.Valid {
		rows, err := queries.ListPlayerBets(ctx, s.pool, betdb.ListPlayerBetsParams{
			BrandID: brandID, PlayerID: player.UUID, AfterAcceptedAt: afterAt, AfterID: afterID, PageSize: size + 1,
		})
		if err != nil {
			return nil, s.internal(ctx, "ListBets", err)
		}
		for _, row := range rows {
			bet := betOf(row.ID, row.PlayerID, row.Currency, row.Stake, row.AcceptedAt, row.SettledAt, row.VoidedAt,
				Selection{ID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion})
			bet.Outcome, bet.Payout, bet.ResultVersion = Outcome(row.Outcome), row.Payout, row.ResultVersion
			bets = append(bets, bet)
		}
	} else {
		rows, err := queries.ListBrandBets(ctx, s.pool, betdb.ListBrandBetsParams{
			BrandID: brandID, AfterAcceptedAt: afterAt, AfterID: afterID, PageSize: size + 1,
		})
		if err != nil {
			return nil, s.internal(ctx, "ListBets", err)
		}
		for _, row := range rows {
			bet := betOf(row.ID, row.PlayerID, row.Currency, row.Stake, row.AcceptedAt, row.SettledAt, row.VoidedAt,
				Selection{ID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion})
			bet.Outcome, bet.Payout, bet.ResultVersion = Outcome(row.Outcome), row.Payout, row.ResultVersion
			bets = append(bets, bet)
		}
	}

	response := &walletv1.ListBetsResponse{}
	if len(bets) > int(size) {
		bets = bets[:size]
		last := bets[len(bets)-1]
		response.NextPageToken = pageToken(last.AcceptedAt, last.ID)
	}
	response.Bets = make([]*betv1.Bet, len(bets))
	for i, bet := range bets {
		response.Bets[i] = bet.proto()
	}
	return response, nil
}

// GetBalance returns the balance of the player in the currency of the
// request, or every balance it has when the request names none.
func (s *Server) GetBalance(ctx context.Context, req *walletv1.GetBalanceRequest) (*walletv1.GetBalanceResponse, error) {
	brandID, playerID, err := parsePlayer(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	if req.GetCurrency() == "" {
		balances, err := ledger.Balances(ctx, s.pool, brandID, playerID)
		if err != nil {
			return nil, s.internal(ctx, "GetBalance", err)
		}
		response := &walletv1.GetBalanceResponse{Balances: make([]*walletv1.Balance, len(balances))}
		for i, balance := range balances {
			response.Balances[i] = balanceProto(balance)
		}
		return response, nil
	}
	currency, err := s.parseCurrency(req.GetCurrency())
	if err != nil {
		return nil, err
	}
	balance, err := ledger.BalanceOf(ctx, s.pool, brandID, playerID, currency)
	if err != nil {
		return nil, s.internal(ctx, "GetBalance", err)
	}
	return &walletv1.GetBalanceResponse{Balance: balanceProto(balance), Balances: []*walletv1.Balance{balanceProto(balance)}}, nil
}

func parseOptionalPlayer(player string) (uuid.NullUUID, error) {
	if player == "" {
		return uuid.NullUUID{}, nil
	}
	id, err := parseID("player_id", player)
	return uuid.NullUUID{UUID: id, Valid: err == nil}, err
}

func betOf(id, playerID uuid.UUID, currency string, stake money.Amount, acceptedAt time.Time, settledAt, voidedAt *time.Time, selection Selection) Bet {
	return Bet{
		ID:         id,
		PlayerID:   playerID,
		Currency:   currency,
		Stake:      stake,
		Selection:  selection,
		AcceptedAt: acceptedAt,
		SettledAt:  settledAt,
		VoidedAt:   voidedAt,
	}
}

// pageToken is where the next page starts: after the last bet of this one,
// by the moment of its acceptance, in microseconds as the database keeps it,
// and its id.
func pageToken(acceptedAt time.Time, id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(acceptedAt.UnixMicro(), 10) + "_" + id.String()))
}

func readPageToken(token string) (time.Time, uuid.UUID, error) {
	if token == "" {
		return firstPageAt, firstPageID, nil
	}
	refused := invalid("page_token %q is not one ListBets gave", token)
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	micros, id, found := strings.Cut(string(decoded), "_")
	if !found {
		return time.Time{}, uuid.Nil, refused
	}
	at, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	betID, err := uuid.Parse(id)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	return time.UnixMicro(at).UTC(), betID, nil
}
