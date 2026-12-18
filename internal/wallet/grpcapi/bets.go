package grpcapi

import (
	"context"
	"time"

	"github.com/google/uuid"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/app"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pagetoken"
)

// PlaceBet takes a bet. A refusal by a rule is an answer, stored under the
// key; a request that cannot be read is INVALID_ARGUMENT, and nothing is
// stored for it.
func (s *Server) PlaceBet(ctx context.Context, req *walletv1.PlaceBetRequest) (*walletv1.PlaceBetResponse, error) {
	// Asked before the request is read: while the service starts, every
	// PlaceBet is UNAVAILABLE, whatever it carries.
	if err := s.wallet.Ready(); err != nil {
		return nil, s.failure(ctx, "PlaceBet", err)
	}
	bet, err := s.readBet(req)
	if err != nil {
		return nil, err
	}
	response, err := s.wallet.PlaceBet(ctx, bet)
	if err != nil {
		return nil, s.failure(ctx, "PlaceBet", err)
	}
	return response, nil
}

// oddsOfOne pay back the stake and no more: real odds are above them, and
// bet.bet_selections takes no others.
var oddsOfOne = mustAmount("1")

// readBet reads a PlaceBet. A stake outside the bounds is a refusal by a
// rule, stored with the key: only one that is no number is refused here.
func (s *Server) readBet(req *walletv1.PlaceBetRequest) (app.BetRequest, error) {
	var r app.BetRequest
	var err error
	if r.BrandID, r.PlayerID, err = parsePlayer(req.GetBrandId(), req.GetPlayerId()); err != nil {
		return app.BetRequest{}, err
	}
	if r.Key, err = parseKey(req.GetIdempotencyKey()); err != nil {
		return app.BetRequest{}, err
	}
	if r.Currency, err = s.parseCurrency(req.GetCurrency()); err != nil {
		return app.BetRequest{}, err
	}
	if len(req.GetSelections()) != 1 {
		return app.BetRequest{}, invalid("a bet has exactly one selection, this one has %d", len(req.GetSelections()))
	}
	if r.Selection, err = readSelection(req.GetSelections()[0]); err != nil {
		return app.BetRequest{}, err
	}
	if r.Stake, err = money.Parse(req.GetStake()); err != nil {
		return app.BetRequest{}, invalid("stake %q is not a decimal number", req.GetStake())
	}
	r.RefuseHigher = req.GetRefuseHigherOdds()
	return r, nil
}

func readSelection(selection *betv1.BetSelection) (betting.Selection, error) {
	id, err := parseID("selection_id", selection.GetSelectionId())
	if err != nil {
		return betting.Selection{}, err
	}
	s := betting.Selection{ID: ids.SelectionID{UUID: id}}
	if s.Odds, err = money.Parse(selection.GetOdds()); err != nil {
		return betting.Selection{}, invalid("odds %q are not a decimal number", selection.GetOdds())
	}
	if s.Odds.Cmp(oddsOfOne) <= 0 {
		return betting.Selection{}, invalid("odds %q are not above 1", selection.GetOdds())
	}
	if s.OddsVersion = selection.GetOddsVersion(); s.OddsVersion < 1 {
		return betting.Selection{}, invalid("odds_version %d is below 1", s.OddsVersion)
	}
	return s, nil
}

// GetBet returns a bet of the brand, of the player when the request names
// one.
func (s *Server) GetBet(ctx context.Context, req *walletv1.GetBetRequest) (*walletv1.GetBetResponse, error) {
	brandID, player, betID, err := readBetOf(req.GetBrandId(), req.GetPlayerId(), req.GetBetId())
	if err != nil {
		return nil, err
	}
	bet, err := s.wallet.GetBet(ctx, brandID, player, betID)
	if err != nil {
		return nil, s.failure(ctx, "GetBet", err)
	}
	return &walletv1.GetBetResponse{Bet: app.BetProto(bet)}, nil
}

// VoidBet returns a bet to its player; a voided bet is answered as it is.
func (s *Server) VoidBet(ctx context.Context, req *walletv1.VoidBetRequest) (*walletv1.VoidBetResponse, error) {
	brandID, player, betID, err := readBetOf(req.GetBrandId(), req.GetPlayerId(), req.GetBetId())
	if err != nil {
		return nil, err
	}
	bet, err := s.wallet.VoidBet(ctx, brandID, player, betID)
	if err != nil {
		return nil, s.failure(ctx, "VoidBet", err)
	}
	return &walletv1.VoidBetResponse{Bet: app.BetProto(bet)}, nil
}

// SettleBetManually settles a bet by hand. A voided bet is
// FAILED_PRECONDITION BET_VOIDED, one settled by hand with another outcome
// FAILED_PRECONDITION ALREADY_SETTLED_MANUALLY.
func (s *Server) SettleBetManually(ctx context.Context, req *walletv1.SettleBetManuallyRequest) (*walletv1.SettleBetManuallyResponse, error) {
	brandID, player, betID, err := readBetOf(req.GetBrandId(), req.GetPlayerId(), req.GetBetId())
	if err != nil {
		return nil, err
	}
	outcome, known := app.ReadOutcome(req.GetOutcome())
	if !known {
		return nil, invalid("outcome %s is not win, lose or void", req.GetOutcome())
	}
	bet, err := s.wallet.SettleBetManually(ctx, brandID, player, betID, outcome)
	if err != nil {
		return nil, s.failure(ctx, "SettleBetManually", err)
	}
	return &walletv1.SettleBetManuallyResponse{Bet: app.BetProto(bet)}, nil
}

// readBetOf reads the brand, the player that may be unset, and the bet a
// request names, in that order.
func readBetOf(brand, player, bet string) (ids.BrandID, *ids.PlayerID, ids.BetID, error) {
	brandID, err := parseID("brand_id", brand)
	if err != nil {
		return ids.BrandID{}, nil, ids.BetID{}, err
	}
	playerID, err := parseOptionalPlayer(player)
	if err != nil {
		return ids.BrandID{}, nil, ids.BetID{}, err
	}
	betID, err := parseID("bet_id", bet)
	if err != nil {
		return ids.BrandID{}, nil, ids.BetID{}, err
	}
	return ids.BrandID{UUID: brandID}, playerID, ids.BetID{UUID: betID}, nil
}

// The place the first page starts after: later than any bet.
var (
	firstPageAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
	firstPageID = ids.BetID{UUID: uuid.Max}
)

// earliest is the start of a period that names none: before any bet.
var earliest = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)

// ListBets returns the player's bets, or the brand's for a member of staff,
// the newest first, a page at a time: of one status when the request names
// one, and accepted within the period it names.
func (s *Server) ListBets(ctx context.Context, req *walletv1.ListBetsRequest) (*walletv1.ListBetsResponse, error) {
	page, size, err := readBetPage(req)
	if err != nil {
		return nil, err
	}
	bets, err := s.wallet.ListBets(ctx, page)
	if err != nil {
		return nil, s.failure(ctx, "ListBets", err)
	}
	response := &walletv1.ListBetsResponse{}
	if len(bets) > int(size) {
		bets = bets[:size]
		last := bets[len(bets)-1]
		response.NextPageToken = pagetoken.Encode(last.AcceptedAt, last.ID.UUID)
	}
	response.Bets = make([]*betv1.Bet, len(bets))
	for i, bet := range bets {
		response.Bets[i] = app.BetProto(bet)
	}
	return response, nil
}

// readBetPage reads which page of bets a ListBets asks for and its size. The
// page reads one bet more than its size, to tell whether another follows.
func readBetPage(req *walletv1.ListBetsRequest) (app.BetPage, int32, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return app.BetPage{}, 0, err
	}
	player, err := parseOptionalPlayer(req.GetPlayerId())
	if err != nil {
		return app.BetPage{}, 0, err
	}
	size, err := pageSizeOf(req.GetPageSize())
	if err != nil {
		return app.BetPage{}, 0, err
	}
	page := app.BetPage{BrandID: ids.BrandID{UUID: brandID}, Player: player, From: earliest, AfterAt: firstPageAt, AfterID: firstPageID, Limit: size + 1}
	var to *time.Time
	if page.Status, page.From, to, err = readBetFilter(req); err != nil {
		return app.BetPage{}, 0, err
	}
	if token := req.GetPageToken(); token != "" {
		at, id, err := pagetoken.Decode(token)
		if err != nil {
			return app.BetPage{}, 0, invalid("page_token %q is not one ListBets gave", token)
		}
		page.AfterAt, page.AfterID = at, ids.BetID{UUID: id}
	} else if to != nil {
		// The period's end is where the first page starts: a bet accepted
		// at it or later comes before the first one listed.
		page.AfterAt, page.AfterID = *to, ids.BetID{}
	}
	return page, size, nil
}

// readBetFilter reads the status and the period a ListBets names: from
// earliest and to nil when it names none.
func readBetFilter(req *walletv1.ListBetsRequest) (betStatus betting.Status, from time.Time, to *time.Time, err error) {
	switch req.GetStatus() {
	case betv1.BetStatus_BET_STATUS_UNSPECIFIED:
	case betv1.BetStatus_BET_STATUS_ACCEPTED:
		betStatus = betting.StatusAccepted
	case betv1.BetStatus_BET_STATUS_SETTLED:
		betStatus = betting.StatusSettled
	case betv1.BetStatus_BET_STATUS_VOIDED:
		betStatus = betting.StatusVoided
	default:
		return "", time.Time{}, nil, invalid("status %d is no status of a bet", req.GetStatus())
	}
	from = earliest
	if accepted := req.GetAcceptedFrom(); accepted != nil {
		if err := accepted.CheckValid(); err != nil {
			return "", time.Time{}, nil, invalid("accepted_from is not a time")
		}
		from = accepted.AsTime()
	}
	if accepted := req.GetAcceptedTo(); accepted != nil {
		if err := accepted.CheckValid(); err != nil {
			return "", time.Time{}, nil, invalid("accepted_to is not a time")
		}
		end := accepted.AsTime()
		to = &end
	}
	return betStatus, from, to, nil
}
