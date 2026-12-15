package betting

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// The steps of PlaceBet that write, in their order: the names afterWrite is
// called with.
const (
	stepKey            = "key"
	stepDay            = "day"
	stepHold           = "hold"
	stepDayTotal       = "day total"
	stepBet            = "bet"
	stepSelection      = "selection"
	stepBetAccepted    = "BetAccepted"
	stepBalanceChanged = "BalanceChanged"
	stepAnswer         = "answer"
)

// errKeyUsedUp means that the key did its work before, a bet or a deposit,
// and its row in the keys of the API has run out and was deleted: the key
// is used up for good.
var errKeyUsedUp = errors.New("the idempotency key was used before, and its row has run out")

// placeRequest is a PlaceBet that could be read.
type placeRequest struct {
	brandID   uuid.UUID
	playerID  uuid.UUID
	key       string
	selection Selection
	stake     money.Amount
	currency  string
	// refuseHigher refuses the bet when the odds of the line rose above the
	// requested ones (DEC-100167).
	refuseHigher bool
}

// PlaceBet takes a bet (MEC-BET-PLACEMENT). The key of the request, the bet,
// the hold of its stake and its two events are written by one transaction;
// a refusal by a rule is the answer stored under the key, with nothing else
// of the transaction but the row of the day or the hold account it may have
// opened.
//
// The rows are locked in one order, the same in every transaction that
// takes more than one of them: the key, the day of the player in the
// currency, the accounts of the player, the smaller id first. A deposit and
// a settlement do not lock the day, so no two transactions wait for each
// other in a circle.
func (s *Server) PlaceBet(ctx context.Context, req *walletv1.PlaceBetRequest) (*walletv1.PlaceBetResponse, error) {
	select {
	case <-s.line.Ready():
	default:
		return nil, status.Error(codes.Unavailable, "the service is still reading the line: try again")
	}
	r, err := s.parsePlaceBet(req)
	if err != nil {
		return nil, err
	}
	key := idem.Key{Scope: r.brandID.String() + ":" + r.playerID.String(), Value: r.key}

	var (
		answer   []byte
		repeated bool
	)
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		answer, repeated, err = s.keys.Run(ctx, tx, key, r.hash(), func(ctx context.Context) ([]byte, error) {
			if err := s.step(ctx, stepKey); err != nil {
				return nil, err
			}
			response, err := s.place(ctx, tx, r)
			if err != nil {
				return nil, err
			}
			return proto.Marshal(response)
		})
		if err != nil {
			return err
		}
		return s.step(ctx, stepAnswer)
	})
	switch {
	case errors.Is(err, idem.ErrKeyReused), errors.Is(err, errKeyUsedUp):
		return nil, status.Error(codes.FailedPrecondition, "IDEMPOTENCY_KEY_REUSED: the idempotency key was used for another request")
	case errors.Is(err, idem.ErrBusy):
		return nil, status.Error(codes.Aborted, "a request with this idempotency key is still running: try again")
	case isStatus(err):
		// The currency of the brand refused the request: nothing is stored.
		return nil, err
	case err != nil:
		return nil, s.internal(ctx, "PlaceBet", err)
	}

	response := &walletv1.PlaceBetResponse{}
	if err := proto.Unmarshal(answer, response); err != nil {
		return nil, s.internal(ctx, "PlaceBet", fmt.Errorf("read the stored answer: %w", err))
	}
	if !repeated {
		s.placed.WithLabelValues(resultOf(response)).Inc()
	}
	return response, nil
}

// place makes the bet in tx, after the key is in, and returns the answer to
// store: the bet accepted, or refused by a rule.
func (s *Server) place(ctx context.Context, tx pgx.Tx, r placeRequest) (*walletv1.PlaceBetResponse, error) {
	queries := betdb.New()

	// The key of the API is new; the key of a bet may still be taken.
	taken, err := queries.BetExistsForKey(ctx, tx, betdb.BetExistsForKeyParams{BrandID: r.brandID, PlayerID: r.playerID, IdempotencyKey: r.key})
	if err != nil {
		return nil, fmt.Errorf("look for a bet with the key: %w", err)
	}
	if taken {
		return nil, errKeyUsedUp
	}

	// The currency of the brand, by its key and without a lock: a currency
	// the brand has not enabled, or a stake with more digits than it has,
	// is a request that cannot be read, and the transaction rolls back.
	rule, err := s.currencyRuleOf(ctx, tx, r.brandID, r.currency, r.stake)
	if err != nil {
		return nil, err
	}

	// The player, from the projection, without a lock.
	player, err := queries.FindPlayer(ctx, tx, r.playerID)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED, money.Amount{}), nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the player: %w", err)
	}
	if player.Deleted || playerStatus(player.Status) != playerActive || player.BrandID != r.brandID {
		return rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED, money.Amount{}), nil
	}
	// The bounds of the currency of the brand, those of the configuration
	// for a brand without settings.
	if r.stake.Cmp(rule.stakeMin) < 0 || r.stake.Cmp(rule.stakeMax) > 0 {
		return rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED, money.Amount{}), nil
	}

	// The line, from memory.
	if code, current := s.line.check(r.selection.ID, r.selection.Odds, r.refuseHigher); code != walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_UNSPECIFIED {
		return rejected(code, current), nil
	}

	// Lock 1: the day of the player in the currency.
	day := betdb.OpenDayParams{BrandID: r.brandID, PlayerID: r.playerID, Currency: r.currency}
	if err := queries.OpenDay(ctx, tx, day); err != nil {
		return nil, fmt.Errorf("open the day of the player: %w", err)
	}
	if err := s.step(ctx, stepDay); err != nil {
		return nil, err
	}
	staked, err := queries.LockDay(ctx, tx, betdb.LockDayParams(day))
	if err != nil {
		return nil, fmt.Errorf("lock the day of the player: %w", err)
	}
	if player.Limited && staked.Add(r.stake).Cmp(player.DailyStake) > 0 {
		return rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED, money.Amount{}), nil
	}

	// Lock 2: the accounts of the player, inside the hold.
	betID, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("make the id of the bet: %w", err)
	}
	hold, err := ledger.Reserve(ctx, tx, ledger.ReserveParams{
		BrandID:  r.brandID,
		PlayerID: r.playerID,
		Currency: r.currency,
		Amount:   r.stake,
		BetID:    betID,
	})
	if errors.Is(err, ledger.ErrInsufficientFunds) {
		return rejected(walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_INSUFFICIENT_FUNDS, money.Amount{}), nil
	}
	if err != nil {
		return nil, fmt.Errorf("hold the stake: %w", err)
	}
	if err := s.step(ctx, stepHold); err != nil {
		return nil, err
	}

	// The day under its lock: the condition repeats the check above, as a
	// second line after it.
	added, err := queries.AddToDay(ctx, tx, betdb.AddToDayParams{
		Stake:      r.stake,
		BrandID:    r.brandID,
		PlayerID:   r.playerID,
		Currency:   r.currency,
		Limited:    player.Limited,
		DailyStake: player.DailyStake,
	})
	if err != nil {
		return nil, fmt.Errorf("add the stake to the day: %w", err)
	}
	if added != 1 {
		return nil, fmt.Errorf("the stake went onto %d days, want 1: the day passed its limit under the lock", added)
	}
	if err := s.step(ctx, stepDayTotal); err != nil {
		return nil, err
	}

	acceptedAt, err := queries.InsertBet(ctx, tx, betdb.InsertBetParams{
		ID:             betID,
		BrandID:        r.brandID,
		PlayerID:       r.playerID,
		IdempotencyKey: r.key,
		Currency:       r.currency,
		Stake:          r.stake,
		Status:         string(StatusAccepted),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// The unique index of the bets: what decides, whatever the look
		// above found.
		return nil, errKeyUsedUp
	}
	if err != nil {
		return nil, fmt.Errorf("insert the bet: %w", err)
	}
	if err := s.step(ctx, stepBet); err != nil {
		return nil, err
	}
	err = queries.InsertSelection(ctx, tx, betdb.InsertSelectionParams{
		BetID:       betID,
		SelectionID: r.selection.ID,
		Odds:        r.selection.Odds,
		OddsVersion: r.selection.OddsVersion,
	})
	if err != nil {
		return nil, fmt.Errorf("insert the selection of the bet: %w", err)
	}
	if err := s.step(ctx, stepSelection); err != nil {
		return nil, err
	}

	bet := Bet{
		ID:         betID,
		PlayerID:   r.playerID,
		Currency:   r.currency,
		Stake:      r.stake,
		Selection:  r.selection,
		AcceptedAt: acceptedAt,
	}
	balance, err := ledger.BalanceOf(ctx, tx, r.brandID, r.playerID, r.currency)
	if err != nil {
		return nil, err
	}
	accepted, err := s.betAccepted(r.brandID, bet)
	if err != nil {
		return nil, err
	}
	if err := outbox.Add(ctx, tx, accepted); err != nil {
		return nil, err
	}
	if err := s.step(ctx, stepBetAccepted); err != nil {
		return nil, err
	}
	changed, err := s.balanceChanged(r.brandID, r.playerID, balance, hold, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_ACCEPTED)
	if err != nil {
		return nil, err
	}
	if err := outbox.Add(ctx, tx, changed); err != nil {
		return nil, err
	}
	if err := s.step(ctx, stepBalanceChanged); err != nil {
		return nil, err
	}

	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{
		Bet:     bet.proto(),
		Balance: balanceProto(balance),
	}}}, nil
}

// betAccepted is the event of an accepted bet: the first version of the
// bet, keyed by the player.
func (s *Server) betAccepted(brandID uuid.UUID, bet Bet) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: s.cfg.Topics.Bets,
		Key:   bet.PlayerID.String(),
		Message: &betv1.BetAccepted{
			Envelope:   envelope(eventID, 1, brandID, bet.AcceptedAt),
			BetId:      bet.ID.String(),
			PlayerId:   bet.PlayerID.String(),
			Selections: bet.proto().GetSelections(),
			Stake:      bet.Stake.String(),
			Currency:   bet.Currency,
		},
	}, nil
}

// balanceChanged is the event of a balance an operation of the ledger left,
// with the version of the balance, keyed by the player.
func (s *Server) balanceChanged(brandID, playerID uuid.UUID, balance ledger.Balance, op ledger.Operation, reason walletv1.BalanceChangeReason) (outbox.Event, error) {
	return balanceChangedEvent(s.cfg.Topics.Wallet, brandID, playerID, balance, op, reason)
}

func balanceChangedEvent(topic string, brandID, playerID uuid.UUID, balance ledger.Balance, op ledger.Operation, reason walletv1.BalanceChangeReason) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: topic,
		Key:   playerID.String(),
		Message: &walletv1.BalanceChanged{
			Envelope:   envelope(eventID, balance.Version, brandID, op.CreatedAt),
			PlayerId:   playerID.String(),
			Currency:   balance.Currency,
			Available:  balance.Available.String(),
			Held:       balance.Held.String(),
			LedgerTxId: op.ID.String(),
			Reason:     reason,
		},
	}, nil
}

func envelope(eventID uuid.UUID, version int64, brandID uuid.UUID, at time.Time) *commonv1.Envelope {
	return &commonv1.Envelope{
		EventId:       eventID.String(),
		EntityVersion: version,
		BrandId:       brandID.String(),
		OccurredAt:    timestamppb.New(at),
	}
}

func balanceProto(b ledger.Balance) *walletv1.Balance {
	return &walletv1.Balance{Currency: b.Currency, Available: b.Available.String(), Held: b.Held.String()}
}

func rejected(code walletv1.PlaceBetRejectionCode, currentOdds money.Amount) *walletv1.PlaceBetResponse {
	refusal := &walletv1.PlaceBetRejected{Code: code}
	if code == walletv1.PlaceBetRejectionCode_PLACE_BET_REJECTION_CODE_ODDS_CHANGED {
		refusal.CurrentOdds = currentOdds.String()
	}
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: refusal}}
}

// resultOf is the label of an answer in bets_total.
func resultOf(response *walletv1.PlaceBetResponse) string {
	if refusal := response.GetRejected(); refusal != nil {
		return refusal.GetCode().String()
	}
	return "accepted"
}

// parsePlaceBet reads the request; what cannot be read is InvalidArgument,
// and nothing is stored for it.
func (s *Server) parsePlaceBet(req *walletv1.PlaceBetRequest) (placeRequest, error) {
	var r placeRequest
	var err error
	if r.brandID, r.playerID, err = parsePlayer(req.GetBrandId(), req.GetPlayerId()); err != nil {
		return placeRequest{}, err
	}
	if r.key, err = parseKey(req.GetIdempotencyKey()); err != nil {
		return placeRequest{}, err
	}
	if r.currency, err = s.parseCurrency(req.GetCurrency()); err != nil {
		return placeRequest{}, err
	}
	if len(req.GetSelections()) != 1 {
		return placeRequest{}, invalid("a bet has exactly one selection, this one has %d", len(req.GetSelections()))
	}
	selection := req.GetSelections()[0]
	if r.selection.ID, err = parseID("selection_id", selection.GetSelectionId()); err != nil {
		return placeRequest{}, err
	}
	if r.selection.Odds, err = money.Parse(selection.GetOdds()); err != nil {
		return placeRequest{}, invalid("odds %q are not a decimal number", selection.GetOdds())
	}
	if r.selection.Odds.Cmp(oddsOfOne) <= 0 {
		return placeRequest{}, invalid("odds %q are not above 1", selection.GetOdds())
	}
	if r.selection.OddsVersion = selection.GetOddsVersion(); r.selection.OddsVersion < 1 {
		return placeRequest{}, invalid("odds_version %d is below 1", r.selection.OddsVersion)
	}
	// A stake outside the bounds is a refusal by a rule, stored with the
	// key: only one that is no number at all is refused here.
	if r.stake, err = money.Parse(req.GetStake()); err != nil {
		return placeRequest{}, invalid("stake %q is not a decimal number", req.GetStake())
	}
	r.refuseHigher = req.GetRefuseHigherOdds()
	return r, nil
}

// oddsOfOne are odds that pay back the stake and no more: real odds are
// above them, and bet.bet_selections takes no others.
var oddsOfOne = mustAmount("1")

// mustAmount reads an amount written in the code.
func mustAmount(s string) money.Amount {
	amount, err := money.Parse(s)
	if err != nil {
		panic(err)
	}
	return amount
}

// hash is what tells this request from another one with the same key. The
// amounts are taken as numbers, so "10.50" and "10.5" are one request. The
// flag refuse_higher_odds is a field of the hash only when it is set: a
// request without it has the hash it had before the flag was added, and a
// key stored then still answers its repeat.
func (r placeRequest) hash() idem.Hash {
	fields := []string{
		r.selection.ID.String(),
		r.selection.Odds.String(),
		strconv.FormatInt(r.selection.OddsVersion, 10),
		r.stake.String(),
		r.currency,
	}
	if r.refuseHigher {
		fields = append(fields, "refuse_higher_odds")
	}
	return idem.HashOf(fields...)
}

// isStatus reports whether err is a status of gRPC: an answer a step chose,
// passed on as it is.
func isStatus(err error) bool {
	if err == nil {
		return false
	}
	_, ok := status.FromError(err)
	return ok
}
