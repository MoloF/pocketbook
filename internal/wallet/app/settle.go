package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// ErrInvalidSettlement means that a BetSettled can never be applied: it
// cannot be read, it names a bet the service does not have or one of
// another brand or player, or the ledger refuses the money it asks for. The
// consumer sends it to the dead-letter topic.
//
// The "betting:" prefix is older than this package and stays: the text is
// the reason the DLQ and the logs carry.
var ErrInvalidSettlement = errors.New("betting: a settlement that cannot be applied")

// InboxSettlements is the consumer the settlements' inbox is kept under:
// the consumer group of settlement.events.
const InboxSettlements = "wallet-settlement"

// The reasons a settlement is skipped: the label of
// settlement_skipped_total.
const (
	skippedVoided = "voided"
	skippedManual = "manual"
	skippedStale  = "stale"
)

// Settler applies settlement-service's results to the bets: the latch
// settled_at, the latest version's result and the money of the difference,
// in one transaction with the event's inbox row and the events it gives.
type Settler struct {
	// pool leads to a PgBouncer alias of its own, apart from the requests
	// and the rest of the background: a burst of settlements after a large
	// match takes neither's connections.
	pool   *pgxpool.Pool
	inbox  *inbox.Inbox
	topics Topics
	logger *slog.Logger

	// skipped counts the settlements that moved nothing, by reason.
	skipped *prometheus.CounterVec
	ledger  *LedgerMetrics
}

// NewSettler returns the settlements' applier on its own pool, with the
// ledger's operations counted by metrics.
func NewSettler(topics Topics, pool *pgxpool.Pool, metrics *LedgerMetrics, logger *slog.Logger) (*Settler, error) {
	if topics.Bets == "" || topics.Wallet == "" {
		return nil, errors.New("settler: the topic of the bets and of the balances are needed")
	}
	in, err := inbox.New(InboxSettlements)
	if err != nil {
		return nil, err
	}
	return &Settler{
		pool:   pool,
		inbox:  in,
		topics: topics,
		logger: logger,
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_skipped_total",
			Help: "Settlements that were not applied to their bet, by reason: voided, the bet was voided; manual, the bet was settled by hand; " +
				"stale, the bet has this version of the result or a newer one.",
		}, []string{"reason"}),
		ledger: metrics,
	}, nil
}

// Collectors returns the settlements' metrics, for Telemetry.Register.
func (s *Settler) Collectors() []prometheus.Collector {
	return append([]prometheus.Collector{s.skipped}, s.inbox.Collectors()...)
}

// settled is a BetSettled that could be read.
type settled struct {
	eventID       uuid.UUID
	brandID       ids.BrandID
	betID         ids.BetID
	playerID      ids.PlayerID
	outcome       betting.Outcome
	payout        money.Amount
	resultVersion int64
}

// Apply applies one BetSettled. The inbox drops a repeated event. A result
// whose version the bet has applied already or passed, and one for a bet
// voided or settled by hand, change nothing. A bet's first settlement sets
// the latch and takes the stake out of the hold; a later one moves the
// difference between the new payout and what the bet has paid.
//
// An error wrapping ErrInvalidSettlement is for the dead-letter topic; any
// other error may pass, and the event is tried again.
func (s *Settler) Apply(ctx context.Context, event *settlementv1.BetSettled) error {
	in, err := readSettled(event)
	if err != nil {
		return err
	}
	var done application
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		done = application{}
		first, err := s.inbox.Record(ctx, tx, in.eventID)
		if err != nil || !first {
			return err
		}
		done, err = s.apply(ctx, tx, in)
		return err
	})
	if err != nil {
		return err
	}
	s.ledger.committedFor(done.bet, done.op)
	if done.skipped != "" {
		s.skipped.WithLabelValues(done.skipped).Inc()
		if done.skipped == skippedManual {
			s.logger.WarnContext(ctx, "a settlement came for a bet settled by hand and was not applied",
				"bet_id", in.betID.String(), "result_version", in.resultVersion)
		}
	}
	return nil
}

// application is what apply did: the bet and the ledger's operation it
// made, or why the settlement changed nothing.
type application struct {
	bet     betting.Bet
	op      ledger.Operation
	skipped string
}

// apply works in tx after the inbox row.
func (s *Settler) apply(ctx context.Context, tx pgx.Tx, in settled) (application, error) {
	bet, err := lockSettledBet(ctx, tx, in)
	if err != nil {
		return application{}, err
	}
	if reason := skipReason(bet, in); reason != "" {
		return application{skipped: reason}, nil
	}
	op, version, err := settle(ctx, tx, bet, in)
	if err != nil {
		return application{}, err
	}

	bet.Outcome, bet.Payout, bet.ResultVersion = in.outcome, in.payout, in.resultVersion
	applied, err := settlementApplied(s.topics.Bets, bet, version, op, false)
	if err != nil {
		return application{}, err
	}
	if err := outbox.Add(ctx, tx, applied); err != nil {
		return application{}, err
	}
	err = addBalanceChanged(ctx, tx, s.topics.Wallet, bet, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_SETTLED)
	return application{bet: bet, op: op}, err
}

// lockSettledBet locks the bet the result names. The lock puts the bet's
// settlements and its void in a row, so each reads the version the one
// before it applied.
func lockSettledBet(ctx context.Context, tx pgx.Tx, in settled) (betting.Bet, error) {
	bet, found, err := store.LockBet(ctx, tx, in.betID)
	if err != nil {
		return betting.Bet{}, fmt.Errorf("lock the bet %s: %w", in.betID, err)
	}
	if !found {
		return betting.Bet{}, fmt.Errorf("%w: there is no bet %s", ErrInvalidSettlement, in.betID)
	}
	if bet.BrandID != in.brandID || bet.PlayerID != in.playerID {
		return betting.Bet{}, fmt.Errorf("%w: the bet %s is of another brand or player", ErrInvalidSettlement, in.betID)
	}
	return bet, nil
}

// skipReason is why the result changes nothing, empty when it applies.
func skipReason(bet betting.Bet, in settled) string {
	switch {
	case bet.VoidedAt != nil:
		return skippedVoided
	case bet.ManualAt != nil:
		return skippedManual
	case bet.ResultVersion >= in.resultVersion:
		return skippedStale
	}
	return ""
}

// settle moves the money and applies the result, and returns the ledger's
// operation and the bet's next version. A first settlement is a loss for a
// payout of zero and a win for any other.
func settle(ctx context.Context, tx pgx.Tx, bet betting.Bet, in settled) (ledger.Operation, int64, error) {
	if bet.SettledAt != nil {
		return resettle(ctx, tx, bet, in)
	}
	var (
		op  ledger.Operation
		err error
	)
	if in.payout.IsZero() {
		op, err = ledger.Lose(ctx, tx, ledger.LoseParams{
			BrandID: bet.BrandID, PlayerID: bet.PlayerID,
			Stake: bet.Stake, BetID: bet.ID, ResultVersion: in.resultVersion,
		})
	} else {
		op, err = ledger.Win(ctx, tx, ledger.WinParams{
			BrandID: bet.BrandID, PlayerID: bet.PlayerID,
			Stake: bet.Stake, Payout: in.payout, BetID: bet.ID, ResultVersion: in.resultVersion,
		})
	}
	if err != nil {
		return ledger.Operation{}, 0, ledgerError(in, err)
	}
	version, err := store.SettleBet(ctx, tx, bet.ID, in.outcome, in.resultVersion, in.payout)
	if err != nil {
		return ledger.Operation{}, 0, fmt.Errorf("set the latch settled_at of the bet %s: %w", bet.ID, err)
	}
	return op, version, nil
}

// resettle moves the difference to a newer result's payout; the latch stays.
func resettle(ctx context.Context, tx pgx.Tx, bet betting.Bet, in settled) (ledger.Operation, int64, error) {
	payout, err := money.New(in.payout, bet.Stake.Currency())
	if err != nil {
		return ledger.Operation{}, 0, fmt.Errorf("%w: the payout of the bet %s: %w", ErrInvalidSettlement, bet.ID, err)
	}
	op, err := ledger.Resettle(ctx, tx, ledger.ResettleParams{
		BrandID: bet.BrandID, PlayerID: bet.PlayerID,
		Payout: payout, BetID: bet.ID, ResultVersion: in.resultVersion,
	})
	if err != nil {
		return ledger.Operation{}, 0, ledgerError(in, err)
	}
	version, err := store.ResettleBet(ctx, tx, bet.ID, in.outcome, in.resultVersion, in.payout)
	if err != nil {
		return ledger.Operation{}, 0, fmt.Errorf("apply version %d of the result to the bet %s: %w", in.resultVersion, bet.ID, err)
	}
	return op, version, nil
}

// ledgerError tells a refusal of the ledger, which no later attempt changes,
// from a failure that may pass.
func ledgerError(in settled, err error) error {
	for _, refusal := range []error{ledger.ErrNotHeld, ledger.ErrHoldClosed, ledger.ErrKeyReused, ledger.ErrNotSettled, ledger.ErrInsufficientFunds} {
		if errors.Is(err, refusal) {
			return fmt.Errorf("%w: version %d of the result of the bet %s: %w", ErrInvalidSettlement, in.resultVersion, in.betID, err)
		}
	}
	return err
}

// readSettled reads a BetSettled; what cannot be read is an invalid
// settlement.
func readSettled(event *settlementv1.BetSettled) (settled, error) {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidSettlement, fmt.Sprintf(format, args...))
	}
	eventID, err := uuid.Parse(event.GetEnvelope().GetEventId())
	if err != nil || eventID == uuid.Nil {
		return settled{}, invalid("event_id %q is not a UUID", event.GetEnvelope().GetEventId())
	}
	brandID, err := uuid.Parse(event.GetEnvelope().GetBrandId())
	if err != nil || brandID == uuid.Nil {
		return settled{}, invalid("brand_id %q is not a UUID", event.GetEnvelope().GetBrandId())
	}
	betID, err := uuid.Parse(event.GetBetId())
	if err != nil || betID == uuid.Nil {
		return settled{}, invalid("bet_id %q is not a UUID", event.GetBetId())
	}
	playerID, err := uuid.Parse(event.GetPlayerId())
	if err != nil || playerID == uuid.Nil {
		return settled{}, invalid("player_id %q is not a UUID", event.GetPlayerId())
	}
	in := settled{eventID: eventID, brandID: ids.BrandID{UUID: brandID}, betID: ids.BetID{UUID: betID}, playerID: ids.PlayerID{UUID: playerID}}
	var known bool
	if in.outcome, known = ReadOutcome(event.GetOutcome()); !known {
		return settled{}, invalid("the bet %s has the outcome %s", in.betID, event.GetOutcome())
	}
	if in.payout, err = money.Parse(event.GetTargetPayout()); err != nil || in.payout.Sign() < 0 {
		return settled{}, invalid("the bet %s has the payout %q", in.betID, event.GetTargetPayout())
	}
	if in.resultVersion = event.GetResultVersion(); in.resultVersion < 1 {
		return settled{}, invalid("the bet %s has the result version %d, versions start at 1", in.betID, in.resultVersion)
	}
	return in, nil
}
