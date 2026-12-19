package app

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/ids"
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

// BetRequest is a PlaceBet the transport could read.
type BetRequest struct {
	BrandID   ids.BrandID
	PlayerID  ids.PlayerID
	Key       string
	Selection betting.Selection
	Stake     money.Money
	// RefuseHigher refuses the bet when the line's odds rose above the
	// requested ones too.
	RefuseHigher bool
}

// hash tells this request from another one under the same key. Amounts are
// taken as numbers, so "10.50" and "10.5" are one request. The flag enters
// the hash only when set: a request without it hashes as it did before the
// flag came, so a key stored then still answers its repeat.
func (r BetRequest) hash() idem.Hash {
	fields := []string{
		r.Selection.ID.String(),
		r.Selection.Odds.String(),
		strconv.FormatInt(r.Selection.OddsVersion, 10),
		r.Stake.Amount().String(),
		r.Stake.Currency().String(),
	}
	if r.RefuseHigher {
		fields = append(fields, "refuse_higher_odds")
	}
	return idem.HashOf(fields...)
}

// PlaceBet takes a bet. One transaction writes the request's key, the bet,
// the hold of its stake and its two events. A bet refused by a rule leaves
// the key with the refusal and nothing else, but the day's row or the empty
// account it may have opened. The answer is the one stored under the key:
// a repeat gets the first request's answer back. Until the copy of the line
// is read up to date it takes no bet and answers ErrNotReady.
//
// Rows are locked in one order in every transaction that takes more than
// one: the key, the player's day in the currency, the player's accounts by
// id. A deposit and a settlement do not lock the day, so no two
// transactions wait for each other in a circle.
func (w *Wallet) PlaceBet(ctx context.Context, r BetRequest) (*walletv1.PlaceBetResponse, error) {
	if err := w.Ready(); err != nil {
		return nil, err
	}
	key := idem.Key{Scope: r.BrandID.String() + ":" + r.PlayerID.String(), Value: r.Key}
	var (
		answer   []byte
		repeated bool
		hold     ledger.Operation
	)
	err := pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		var err error
		answer, repeated, err = w.keys.Run(ctx, tx, key, r.hash(), func(ctx context.Context) ([]byte, error) {
			if err := w.step(ctx, stepKey); err != nil {
				return nil, err
			}
			response, held, err := w.place(ctx, tx, r)
			if err != nil {
				return nil, err
			}
			hold = held
			return proto.Marshal(response)
		})
		if err != nil {
			return err
		}
		return w.step(ctx, stepAnswer)
	})
	if err != nil {
		return nil, keyError(err)
	}

	response := &walletv1.PlaceBetResponse{}
	if err := proto.Unmarshal(answer, response); err != nil {
		return nil, fmt.Errorf("read the stored answer: %w", err)
	}
	if !repeated {
		w.placed.WithLabelValues(resultOf(response)).Inc()
		w.ledger.committed(hold)
	}
	return response, nil
}

// place makes the bet in tx once its key is in, and returns the answer to
// store: the bet accepted, or refused by a rule, and the hold of an
// accepted bet. Each step refuses the bet, fails the transaction, or lets
// the bet go on.
func (w *Wallet) place(ctx context.Context, tx pgx.Tx, r BetRequest) (*walletv1.PlaceBetResponse, ledger.Operation, error) {
	// The key of the API is new, and still the key of a bet may be taken.
	taken, err := store.BetKeyTaken(ctx, tx, r.BrandID, r.PlayerID, r.Key)
	if err != nil {
		return nil, ledger.Operation{}, fmt.Errorf("look for a bet with the key: %w", err)
	}
	if taken {
		return nil, ledger.Operation{}, errKeyUsedUp
	}

	player, refused, err := w.checkRules(ctx, tx, r)
	if refused != nil || err != nil {
		return refused, ledger.Operation{}, err
	}
	if refused, err := w.lockDay(ctx, tx, r, player); refused != nil || err != nil {
		return refused, ledger.Operation{}, err
	}

	betID, err := uuid.NewV7()
	if err != nil {
		return nil, ledger.Operation{}, fmt.Errorf("make the id of the bet: %w", err)
	}
	bet := betting.Bet{ID: ids.BetID{UUID: betID}, BrandID: r.BrandID, PlayerID: r.PlayerID, Stake: r.Stake, Selection: r.Selection}
	hold, refused, err := w.hold(ctx, tx, bet)
	if refused != nil || err != nil {
		return refused, ledger.Operation{}, err
	}

	if err := w.addToDay(ctx, tx, player, bet); err != nil {
		return nil, ledger.Operation{}, err
	}
	acceptedAt, err := w.insertBet(ctx, tx, r.Key, bet)
	if err != nil {
		return nil, ledger.Operation{}, err
	}
	bet.AcceptedAt = acceptedAt
	balance, err := w.addEvents(ctx, tx, bet, hold)
	if err != nil {
		return nil, ledger.Operation{}, err
	}
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Accepted{Accepted: &walletv1.PlaceBetAccepted{
		Bet:     BetProto(bet),
		Balance: BalanceProto(balance),
	}}}, hold, nil
}

// checkRules checks the bet against the brand's currency, the player's
// copy, the stake's bounds and the line, in that order, each read without a
// lock. A currency the brand has not enabled is an error, not a refusal.
func (w *Wallet) checkRules(ctx context.Context, tx pgx.Tx, r BetRequest) (betting.Player, *walletv1.PlaceBetResponse, error) {
	bounds, err := w.stakeBounds(ctx, tx, r.BrandID, r.Stake)
	if err != nil {
		return betting.Player{}, nil, err
	}
	player, found, err := store.FindPlayer(ctx, tx, r.PlayerID)
	if err != nil {
		return betting.Player{}, nil, fmt.Errorf("read the player: %w", err)
	}
	if !found || !player.MayBet(r.BrandID) {
		return betting.Player{}, rejected(betting.PlayerBlocked, money.Odds{}), nil
	}
	if !bounds.Allow(r.Stake.Amount()) {
		return betting.Player{}, rejected(betting.LimitExceeded, money.Odds{}), nil
	}
	if refusal, oddsNow := w.line.Check(r.Selection.ID, r.Selection.Odds, r.RefuseHigher); refusal != betting.NotRefused {
		return betting.Player{}, rejected(refusal, oddsNow), nil
	}
	return player, nil, nil
}

// lockDay takes the bet's first lock, the player's day in the currency, and
// checks the daily limit against what the day holds under it.
func (w *Wallet) lockDay(ctx context.Context, tx pgx.Tx, r BetRequest, player betting.Player) (*walletv1.PlaceBetResponse, error) {
	day := store.Day{BrandID: r.BrandID, PlayerID: r.PlayerID, Currency: r.Stake.Currency()}
	if err := store.OpenDay(ctx, tx, day); err != nil {
		return nil, fmt.Errorf("open the day of the player: %w", err)
	}
	if err := w.step(ctx, stepDay); err != nil {
		return nil, err
	}
	staked, err := store.LockDay(ctx, tx, day)
	if err != nil {
		return nil, fmt.Errorf("lock the day of the player: %w", err)
	}
	if player.OverDailyLimit(staked, r.Stake.Amount()) {
		return rejected(betting.LimitExceeded, money.Odds{}), nil
	}
	return nil, nil
}

// hold holds the stake. The ledger takes the bet's second lock, on the
// player's accounts.
func (w *Wallet) hold(ctx context.Context, tx pgx.Tx, bet betting.Bet) (ledger.Operation, *walletv1.PlaceBetResponse, error) {
	hold, err := ledger.Reserve(ctx, tx, ledger.ReserveParams{
		BrandID:  bet.BrandID,
		PlayerID: bet.PlayerID,
		Stake:    bet.Stake,
		BetID:    bet.ID,
	})
	if errors.Is(err, ledger.ErrInsufficientFunds) {
		return ledger.Operation{}, rejected(betting.InsufficientFunds, money.Odds{}), nil
	}
	if err != nil {
		return ledger.Operation{}, nil, fmt.Errorf("hold the stake: %w", err)
	}
	return hold, nil, w.step(ctx, stepHold)
}

// addToDay adds the stake to the player's day. The statement's condition
// repeats the limit check made under the lock, as a second line: no row
// changed is an error, not a refusal.
func (w *Wallet) addToDay(ctx context.Context, tx pgx.Tx, player betting.Player, bet betting.Bet) error {
	day := store.Day{BrandID: bet.BrandID, PlayerID: bet.PlayerID, Currency: bet.Stake.Currency()}
	added, err := store.AddToDay(ctx, tx, day, bet.Stake.Amount(), player)
	if err != nil {
		return fmt.Errorf("add the stake to the day: %w", err)
	}
	if added != 1 {
		return fmt.Errorf("the stake went onto %d days, want 1: the day passed its limit under the lock", added)
	}
	return w.step(ctx, stepDayTotal)
}

// insertBet inserts the bet with its selection and returns when it was
// accepted.
func (w *Wallet) insertBet(ctx context.Context, tx pgx.Tx, key string, bet betting.Bet) (time.Time, error) {
	acceptedAt, inserted, err := store.InsertBet(ctx, tx, key, bet)
	if err != nil {
		return time.Time{}, fmt.Errorf("insert the bet: %w", err)
	}
	if !inserted {
		return time.Time{}, errKeyUsedUp
	}
	if err := w.step(ctx, stepBet); err != nil {
		return time.Time{}, err
	}
	if err := store.InsertSelection(ctx, tx, bet); err != nil {
		return time.Time{}, fmt.Errorf("insert the selection of the bet: %w", err)
	}
	return acceptedAt, w.step(ctx, stepSelection)
}

// addEvents writes BetAccepted and BalanceChanged and returns the balance
// the hold left.
func (w *Wallet) addEvents(ctx context.Context, tx pgx.Tx, bet betting.Bet, hold ledger.Operation) (ledger.Balance, error) {
	balance, err := ledger.BalanceOf(ctx, tx, bet.BrandID, bet.PlayerID, bet.Stake.Currency())
	if err != nil {
		return ledger.Balance{}, err
	}
	accepted, err := betAccepted(w.cfg.Topics.Bets, bet)
	if err != nil {
		return ledger.Balance{}, err
	}
	if err := outbox.Add(ctx, tx, accepted); err != nil {
		return ledger.Balance{}, err
	}
	if err := w.step(ctx, stepBetAccepted); err != nil {
		return ledger.Balance{}, err
	}
	changed, err := balanceChanged(w.cfg.Topics.Wallet, bet.BrandID, bet.PlayerID, balance, hold, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_ACCEPTED)
	if err != nil {
		return ledger.Balance{}, err
	}
	if err := outbox.Add(ctx, tx, changed); err != nil {
		return ledger.Balance{}, err
	}
	return balance, w.step(ctx, stepBalanceChanged)
}

// rejected is the answer to a bet refused by a rule; OddsChanged carries the
// line's odds now.
func rejected(refusal betting.Refusal, oddsNow money.Odds) *walletv1.PlaceBetResponse {
	answer := &walletv1.PlaceBetRejected{Code: refusalCodes[refusal]}
	if refusal == betting.OddsChanged {
		answer.CurrentOdds = oddsNow.String()
	}
	return &walletv1.PlaceBetResponse{Result: &walletv1.PlaceBetResponse_Rejected{Rejected: answer}}
}

// resultOf is the answer's label in bets_total.
func resultOf(response *walletv1.PlaceBetResponse) string {
	if refusal := response.GetRejected(); refusal != nil {
		return refusal.GetCode().String()
	}
	return "accepted"
}
