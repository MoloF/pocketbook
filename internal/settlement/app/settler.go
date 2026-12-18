package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// leftOutOverflow is settlement_bets_left_out_total's reason for a bet left
// out with settle.ErrPayoutTooLarge.
const leftOutOverflow = "overflow"

// Settler writes bets' settlements in the caller's transaction: the row and
// its BetSettled. The jobs and the late bets share one, so its counters
// count both.
type Settler struct {
	topic  string
	logger *slog.Logger

	// settled counts the BetSettled written. leftOut counts the bets left
	// out, and logger gets a line for each of them.
	settled prometheus.Counter
	leftOut *prometheus.CounterVec
}

// NewSettler returns the settlements' writer, which writes BetSettled to
// topic.
func NewSettler(topic string, logger *slog.Logger) *Settler {
	return &Settler{
		topic:  topic,
		logger: logger,
		settled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "settlement_bets_settled_total",
			Help: "BetSettled written: a bet settled by a version of its result, by the job of the result or at the arrival of a late bet.",
		}),
		leftOut: newLeftOutCounter(),
	}
}

// Collectors returns the settlements' metrics, for Telemetry.Register.
func (s *Settler) Collectors() []prometheus.Collector {
	return []prometheus.Collector{s.settled, s.leftOut}
}

// newLeftOutCounter returns settlement_bets_left_out_total with every
// reason's series there from the start: increase() sees the first bet left
// out only when its series had a value before it.
func newLeftOutCounter() *prometheus.CounterVec {
	leftOut := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "settlement_bets_left_out_total",
		Help: "Bets a version of their result did not settle, by reason: overflow, the payout has more than 18 digits before the point. " +
			"Left out by its first version, a bet keeps its hold, which VoidBet returns; left out by a later one, it stays settled by the version before, " +
			"and VoidBet returns its stake, not what the later version would have paid.",
	}, []string{"reason"})
	leftOut.WithLabelValues(leftOutOverflow)
	return leftOut
}

// settleBet settles the bet by a version of its result in tx: the
// settlement's row and its BetSettled. inserted is false when the bet is
// settled by this version already, by the job or by the handler of its
// BetAccepted, whichever came first: then nothing is written. A bet whose
// payout no column holds is settle.ErrPayoutTooLarge, before anything is
// written: the caller leaves it out.
func (s *Settler) settleBet(ctx context.Context, tx pgx.Tx, bet settle.Bet, version int64, o settle.Outcome) (inserted bool, err error) {
	payout, err := bet.Payout(o)
	if err != nil {
		return false, fmt.Errorf("the bet %s: %w", bet.ID, err)
	}
	settledAt, inserted, err := store.InsertSettlement(ctx, tx, bet.ID, version, o, payout)
	if err != nil {
		return false, fmt.Errorf("settle the bet %s by version %d: %w", bet.ID, version, err)
	}
	if !inserted {
		return false, nil
	}
	event, err := betSettled(s.topic, bet, version, o, payout, settledAt)
	if err != nil {
		return false, err
	}
	if err := outbox.Add(ctx, tx, event); err != nil {
		return false, err
	}
	return true, nil
}

// count counts n BetSettled written.
func (s *Settler) count(n int) {
	s.settled.Add(float64(n))
}

// leaveOut counts a bet left out with settle.ErrPayoutTooLarge and writes
// its line: the bet and the version, no amount.
func (s *Settler) leaveOut(ctx context.Context, betID ids.BetID, version int64) {
	s.leftOut.WithLabelValues(leftOutOverflow).Inc()
	s.logger.WarnContext(ctx, "a bet is left unsettled: its payout has more than 18 digits before the point",
		"bet_id", betID.String(), "result_version", version)
}

// betSettled is the event of the bet settled by a version of its result.
// The event's entity is the bet's settlement, and its version is the
// result's: a consumer that has applied a version takes no older one.
func betSettled(topic string, bet settle.Bet, version int64, o settle.Outcome, payout money.Amount, at time.Time) (outbox.Event, error) {
	eventID, err := uuid.NewV7()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("make the id of the event: %w", err)
	}
	return outbox.Event{
		Topic: topic,
		Key:   bet.PlayerID.String(),
		Message: &settlementv1.BetSettled{
			Envelope: &commonv1.Envelope{
				EventId:       eventID.String(),
				EntityVersion: version,
				BrandId:       bet.BrandID.String(),
				OccurredAt:    timestamppb.New(at),
			},
			BetId:         bet.ID.String(),
			PlayerId:      bet.PlayerID.String(),
			Outcome:       o.Proto(),
			TargetPayout:  payout.String(),
			ResultVersion: version,
		},
	}, nil
}
