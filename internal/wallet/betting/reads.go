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
	"github.com/jackc/pgx/v5/pgtype"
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
	bet.Outcome, bet.Payout, bet.ResultVersion, bet.ManualAt = Outcome(row.Outcome), row.Payout, row.ResultVersion, row.ManualSettlementAt
	return &walletv1.GetBetResponse{Bet: bet.proto()}, nil
}

// ListBets returns the bets of the player, or of the brand for a member of
// staff, the newest first, a page at a time: of one status when the request
// names one, and accepted within the period it names (DEC-100169).
func (s *Server) ListBets(ctx context.Context, req *walletv1.ListBetsRequest) (*walletv1.ListBetsResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	size, err := pageSizeOf(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	filter, err := readBetFilter(req)
	if err != nil {
		return nil, err
	}
	afterAt, afterID, err := readPageToken(req.GetPageToken())
	if err != nil {
		return nil, err
	}
	// The end of the period is where the first page starts: a bet accepted
	// at it or later comes before the first one listed.
	if req.GetPageToken() == "" && filter.to != nil {
		afterAt, afterID = *filter.to, uuid.Nil
	}

	// One more than the page: whether there is a next page.
	var (
		bets []Bet
		rows []betdb.ListBrandBetsRow
	)
	queries := betdb.New()
	switch {
	case player.Valid:
		var playerRows []betdb.ListPlayerBetsRow
		playerRows, err = queries.ListPlayerBets(ctx, s.pool, betdb.ListPlayerBetsParams{
			BrandID: brandID, PlayerID: player.UUID, Status: filter.status, AcceptedFrom: filter.from,
			AfterAcceptedAt: afterAt, AfterID: afterID, PageSize: size + 1,
		})
		for _, row := range playerRows {
			rows = append(rows, betdb.ListBrandBetsRow(row))
		}
	case filter.status.Valid:
		var statusRows []betdb.ListBrandBetsOfStatusRow
		statusRows, err = queries.ListBrandBetsOfStatus(ctx, s.pool, betdb.ListBrandBetsOfStatusParams{
			BrandID: brandID, Status: filter.status.String, AcceptedFrom: filter.from,
			AfterAcceptedAt: afterAt, AfterID: afterID, PageSize: size + 1,
		})
		for _, row := range statusRows {
			rows = append(rows, betdb.ListBrandBetsRow(row))
		}
	default:
		rows, err = queries.ListBrandBets(ctx, s.pool, betdb.ListBrandBetsParams{
			BrandID: brandID, AcceptedFrom: filter.from, AfterAcceptedAt: afterAt, AfterID: afterID, PageSize: size + 1,
		})
	}
	if err != nil {
		return nil, s.internal(ctx, "ListBets", err)
	}
	for _, row := range rows {
		bet := betOf(row.ID, row.PlayerID, row.Currency, row.Stake, row.AcceptedAt, row.SettledAt, row.VoidedAt,
			Selection{ID: row.SelectionID, Odds: row.Odds, OddsVersion: row.OddsVersion})
		bet.Outcome, bet.Payout, bet.ResultVersion, bet.ManualAt = Outcome(row.Outcome), row.Payout, row.ResultVersion, row.ManualSettlementAt
		bets = append(bets, bet)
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

// betFilter is the filter of ListBets: a status, the start of the period,
// and its end, nil for none.
type betFilter struct {
	status pgtype.Text
	from   time.Time
	to     *time.Time
}

// earliest is the start of a period that names none: before any bet.
var earliest = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)

func readBetFilter(req *walletv1.ListBetsRequest) (betFilter, error) {
	filter := betFilter{from: earliest}
	switch req.GetStatus() {
	case betv1.BetStatus_BET_STATUS_UNSPECIFIED:
	case betv1.BetStatus_BET_STATUS_ACCEPTED:
		filter.status = pgtype.Text{String: string(StatusAccepted), Valid: true}
	case betv1.BetStatus_BET_STATUS_SETTLED:
		filter.status = pgtype.Text{String: string(StatusSettled), Valid: true}
	case betv1.BetStatus_BET_STATUS_VOIDED:
		filter.status = pgtype.Text{String: string(StatusVoided), Valid: true}
	default:
		return betFilter{}, invalid("status %d is no status of a bet", req.GetStatus())
	}
	if from := req.GetAcceptedFrom(); from != nil {
		if err := from.CheckValid(); err != nil {
			return betFilter{}, invalid("accepted_from is not a time")
		}
		filter.from = from.AsTime()
	}
	if to := req.GetAcceptedTo(); to != nil {
		if err := to.CheckValid(); err != nil {
			return betFilter{}, invalid("accepted_to is not a time")
		}
		end := to.AsTime()
		filter.to = &end
	}
	return filter, nil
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

// pageSizeOf is the size of a page: the default when the request names
// none, and never above maxPageSize.
func pageSizeOf(requested int32) (int32, error) {
	switch {
	case requested < 0:
		return 0, invalid("page_size %d is negative", requested)
	case requested == 0:
		return defaultPageSize, nil
	default:
		return min(requested, maxPageSize), nil
	}
}

// idToken is where the next page of a list ordered by id starts: after id.
func idToken(id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id.String()))
}

// readIDToken reads a token of idToken; the first page starts after start.
func readIDToken(token string, start uuid.UUID) (uuid.UUID, bool) {
	if token == "" {
		return start, true
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return uuid.Nil, false
	}
	id, err := uuid.ParseBytes(decoded)
	return id, err == nil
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
