package betting

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/internal/wallet/ledger"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// ErrInvalidSettlement means that a BetSettled of settlement.events can never
// be applied: it cannot be read, it names a bet the service does not have or
// a bet of another brand or player, or the ledger refuses the money it asks
// for. The consumer sends it to the dead-letter topic.
var ErrInvalidSettlement = errors.New("betting: a settlement that cannot be applied")

// InboxSettlements is the consumer the inbox of the settlements is kept
// under: the consumer group of settlement.events.
const InboxSettlements = "wallet-settlement"

// The reasons a settlement is skipped, the label of settlement_skipped_total.
const (
	skippedVoided = "voided"
	skippedManual = "manual"
	skippedStale  = "stale"
)

// Settler applies the settlements of settlement-service to the bets: the
// latch settled_at, the result of the latest version, and the money of the
// difference, in one transaction with the inbox row of the event and the
// events it gives (MEC-SETTLEMENT).
type Settler struct {
	// pool leads to the alias of PgBouncer of the settlements, apart from
	// the requests and the rest of the background (DEC-100137).
	pool   *pgxpool.Pool
	inbox  *inbox.Inbox
	topics Topics
	logger *slog.Logger

	// skipped counts the settlements that moved nothing, by reason:
	// MEC-OBSERVABILITY names it settlement_skipped_total.
	skipped *prometheus.CounterVec
}

// NewSettler returns the applier of the settlements on its own pool.
func NewSettler(topics Topics, pool *pgxpool.Pool, logger *slog.Logger) (*Settler, error) {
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
			Help: "Settlements that were not applied to their bet, by reason: voided, the bet was voided; manual, the bet was settled by hand; stale, the bet has this version of the result or a newer one.",
		}, []string{"reason"}),
	}, nil
}

// Collectors returns the metrics of the settlements, for Telemetry.Register.
func (s *Settler) Collectors() []prometheus.Collector {
	return append([]prometheus.Collector{s.skipped}, s.inbox.Collectors()...)
}

// settled is a BetSettled that could be read.
type settled struct {
	eventID       uuid.UUID
	brandID       uuid.UUID
	betID         uuid.UUID
	playerID      uuid.UUID
	outcome       Outcome
	payout        money.Amount
	resultVersion int64
}

// Apply applies one BetSettled. A repeat of an event is dropped by the inbox;
// an event of a version the bet has applied already, or newer, and an event
// for a bet that is voided or settled by hand change nothing. The first
// settlement of a bet sets the latch and moves the stake out of the hold, a
// later one moves the difference between the new payout and what the bet has
// paid (DEC-100055, DEC-100089).
//
// An error wrapping ErrInvalidSettlement is for the dead-letter topic; any
// other error is temporary, and the event is tried again.
func (s *Settler) Apply(ctx context.Context, event *settlementv1.BetSettled) error {
	in, err := readSettled(event)
	if err != nil {
		return err
	}
	var skipped string
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		skipped = ""
		first, err := s.inbox.Record(ctx, tx, in.eventID)
		if err != nil || !first {
			return err
		}
		skipped, err = s.apply(ctx, tx, in)
		return err
	})
	if err != nil {
		return err
	}
	if skipped != "" {
		s.skipped.WithLabelValues(skipped).Inc()
		if skipped == skippedManual {
			s.logger.WarnContext(ctx, "a settlement came for a bet settled by hand and was not applied",
				"bet_id", in.betID.String(), "result_version", in.resultVersion)
		}
	}
	return nil
}

// apply does the work of Apply in tx, after the inbox row. skipped is the
// reason the settlement changed nothing, empty when it was applied.
func (s *Settler) apply(ctx context.Context, tx pgx.Tx, in settled) (skipped string, err error) {
	queries := betdb.New()
	// The lock on the bet puts its settlements and its void in a row: each
	// reads the version the one before it applied.
	bet, err := queries.LockBet(ctx, tx, in.betID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: there is no bet %s", ErrInvalidSettlement, in.betID)
	}
	if err != nil {
		return "", fmt.Errorf("lock the bet %s: %w", in.betID, err)
	}
	if bet.BrandID != in.brandID || bet.PlayerID != in.playerID {
		return "", fmt.Errorf("%w: the bet %s is of another brand or player", ErrInvalidSettlement, in.betID)
	}
	switch {
	case bet.VoidedAt != nil:
		return skippedVoided, nil
	case bet.SettledByHand:
		return skippedManual, nil
	case bet.ResultVersion >= in.resultVersion:
		return skippedStale, nil
	}

	var (
		op      ledger.Operation
		version int64
	)
	if bet.SettledAt == nil {
		if in.payout.IsZero() {
			op, err = ledger.Lose(ctx, tx, ledger.LoseParams{
				BrandID: bet.BrandID, PlayerID: bet.PlayerID, Currency: bet.Currency,
				Stake: bet.Stake, BetID: bet.ID, ResultVersion: in.resultVersion,
			})
		} else {
			op, err = ledger.Win(ctx, tx, ledger.WinParams{
				BrandID: bet.BrandID, PlayerID: bet.PlayerID, Currency: bet.Currency,
				Stake: bet.Stake, Payout: in.payout, BetID: bet.ID, ResultVersion: in.resultVersion,
			})
		}
		if err != nil {
			return "", ledgerError(in, err)
		}
		row, err := queries.SettleBet(ctx, tx, betdb.SettleBetParams{
			ID:            bet.ID,
			Status:        string(StatusSettled),
			Outcome:       string(in.outcome),
			ResultVersion: in.resultVersion,
			Payout:        in.payout,
		})
		if err != nil {
			return "", fmt.Errorf("set the latch settled_at of the bet %s: %w", bet.ID, err)
		}
		version = row.Version
	} else {
		op, err = ledger.Resettle(ctx, tx, ledger.ResettleParams{
			BrandID: bet.BrandID, PlayerID: bet.PlayerID, Currency: bet.Currency,
			Payout: in.payout, BetID: bet.ID, ResultVersion: in.resultVersion,
		})
		if err != nil {
			return "", ledgerError(in, err)
		}
		version, err = queries.ResettleBet(ctx, tx, betdb.ResettleBetParams{
			ID:            bet.ID,
			Outcome:       string(in.outcome),
			ResultVersion: in.resultVersion,
			Payout:        in.payout,
		})
		if err != nil {
			return "", fmt.Errorf("apply version %d of the result to the bet %s: %w", in.resultVersion, bet.ID, err)
		}
	}

	eventID, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("make the id of the event: %w", err)
	}
	err = outbox.Add(ctx, tx, outbox.Event{
		Topic: s.topics.Bets,
		Key:   bet.PlayerID.String(),
		Message: &betv1.BetSettlementApplied{
			Envelope:      envelope(eventID, version, bet.BrandID, op.CreatedAt),
			BetId:         bet.ID.String(),
			PlayerId:      bet.PlayerID.String(),
			Outcome:       in.outcome.proto(),
			Payout:        in.payout.String(),
			ResultVersion: in.resultVersion,
		},
	})
	if err != nil {
		return "", err
	}
	return "", addBalanceChanged(ctx, tx, s.topics.Wallet, bet.BrandID, bet.PlayerID, bet.Currency, op, walletv1.BalanceChangeReason_BALANCE_CHANGE_REASON_BET_SETTLED)
}

// addBalanceChanged writes BalanceChanged when the operation moved the cash
// or the hold: only then has the balance a new version. A resettlement that
// went to the debt whole leaves the balance as it was, and its event would
// carry a version a consumer has already.
func addBalanceChanged(ctx context.Context, tx pgx.Tx, topic string, brandID, playerID uuid.UUID, currency string, op ledger.Operation, reason walletv1.BalanceChangeReason) error {
	if !op.BalanceMoved {
		return nil
	}
	// Read under the locks the operation took on the two accounts.
	balance, err := ledger.BalanceOf(ctx, tx, brandID, playerID, currency)
	if err != nil {
		return err
	}
	changed, err := balanceChangedEvent(topic, brandID, playerID, balance, op, reason)
	if err != nil {
		return err
	}
	return outbox.Add(ctx, tx, changed)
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
	var in settled
	var err error
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidSettlement, fmt.Sprintf(format, args...))
	}
	if in.eventID, err = uuid.Parse(event.GetEnvelope().GetEventId()); err != nil || in.eventID == uuid.Nil {
		return settled{}, invalid("event_id %q is not a UUID", event.GetEnvelope().GetEventId())
	}
	if in.brandID, err = uuid.Parse(event.GetEnvelope().GetBrandId()); err != nil || in.brandID == uuid.Nil {
		return settled{}, invalid("brand_id %q is not a UUID", event.GetEnvelope().GetBrandId())
	}
	if in.betID, err = uuid.Parse(event.GetBetId()); err != nil || in.betID == uuid.Nil {
		return settled{}, invalid("bet_id %q is not a UUID", event.GetBetId())
	}
	if in.playerID, err = uuid.Parse(event.GetPlayerId()); err != nil || in.playerID == uuid.Nil {
		return settled{}, invalid("player_id %q is not a UUID", event.GetPlayerId())
	}
	var known bool
	if in.outcome, known = outcomeOf(event.GetOutcome()); !known {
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
