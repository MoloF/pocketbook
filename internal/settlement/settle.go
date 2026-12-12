package settlement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settlementdb"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
)

// errInvalid means that a message can never be processed: it cannot be
// read, or it asks for what the tables refuse. The consumer sends it to the
// dead-letter topic of its topic.
var errInvalid = errors.New("settlement: a message that cannot be processed")

// errPayoutTooLarge means that the payout of one bet has more than 18 digits
// before the point: no column of money holds it, and no later attempt
// changes that. It is the bet that cannot be settled, not the result or the
// event that names it: the bet is left out, and the others are settled.
var errPayoutTooLarge = errors.New("settlement: the payout has more than 18 digits before the point")

// leftOutOverflow is the reason of settlement_bets_left_out_total for a bet
// left out with errPayoutTooLarge.
const leftOutOverflow = "overflow"

// newLeftOutCounter returns settlement_bets_left_out_total, with the series
// of every reason there from the start: increase() sees the first bet left
// out only when the series had a value before it.
func newLeftOutCounter() *prometheus.CounterVec {
	leftOut := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "settlement_bets_left_out_total",
		Help: "Bets a version of their result did not settle, by reason: overflow, the payout has more than 18 digits before the point. Left out by its first version, a bet keeps its hold, which VoidBet returns; left out by a later one, it stays settled by the version before, and VoidBet returns its stake, not what the later version would have paid.",
	}, []string{"reason"})
	leftOut.WithLabelValues(leftOutOverflow)
	return leftOut
}

// reportOverflow counts a bet left out with errPayoutTooLarge and writes its
// line: the bet and the version, no amount.
func reportOverflow(ctx context.Context, logger *slog.Logger, leftOut *prometheus.CounterVec, betID uuid.UUID, version int64) {
	leftOut.WithLabelValues(leftOutOverflow).Inc()
	logger.WarnContext(ctx, "a bet is left unsettled: its payout has more than 18 digits before the point",
		"bet_id", betID.String(), "result_version", version)
}

// outcome is the result of a selection as the tables keep it: text, with the
// list of values here.
type outcome string

const (
	outcomeWin  outcome = "win"
	outcomeLose outcome = "lose"
	outcomeVoid outcome = "void"
)

func outcomeOf(o commonv1.Outcome) (outcome, bool) {
	switch o {
	case commonv1.Outcome_OUTCOME_WIN:
		return outcomeWin, true
	case commonv1.Outcome_OUTCOME_LOSE:
		return outcomeLose, true
	case commonv1.Outcome_OUTCOME_VOID:
		return outcomeVoid, true
	default:
		return "", false
	}
}

func (o outcome) proto() commonv1.Outcome {
	switch o {
	case outcomeWin:
		return commonv1.Outcome_OUTCOME_WIN
	case outcomeLose:
		return commonv1.Outcome_OUTCOME_LOSE
	case outcomeVoid:
		return commonv1.Outcome_OUTCOME_VOID
	default:
		return commonv1.Outcome_OUTCOME_UNSPECIFIED
	}
}

// payoutOf is what a bet pays in all under an outcome (DEC-100136): a win
// the stake times the odds, the digits past the 18th dropped in favour of
// the house; a loss nothing; a void the stake. A product with more than 18
// digits before the point is errPayoutTooLarge.
func payoutOf(o outcome, stake, odds money.Amount) (money.Amount, error) {
	switch o {
	case outcomeWin:
		// Today no bet comes near it: WALLET_STAKE_MAX × FEED_RAW_ODDS_MAX
		// is 8000.
		payout, err := stake.MulTrunc(odds)
		if err != nil {
			return money.Amount{}, fmt.Errorf("%w: %w", errPayoutTooLarge, err)
		}
		return payout, nil
	case outcomeLose:
		return money.Amount{}, nil
	case outcomeVoid:
		return stake, nil
	default:
		return money.Amount{}, fmt.Errorf("%w: the outcome %q", errInvalid, o)
	}
}

// bet is a bet to settle, as the projection of the accepted bets keeps it.
type bet struct {
	id, brandID, playerID uuid.UUID
	stake, odds           money.Amount
}

// settle settles the bet by a version of its result in tx: the row of the
// settlement and its BetSettled in the outbox. inserted is false when the
// bet is settled by this version already, by the job or by the handler of
// its BetAccepted, whichever came first: then nothing is written. A bet
// whose payout no column holds is errPayoutTooLarge, before anything is
// written: the caller leaves it out.
func settle(ctx context.Context, tx pgx.Tx, topic string, b bet, version int64, o outcome) (inserted bool, err error) {
	payout, err := payoutOf(o, b.stake, b.odds)
	if err != nil {
		return false, fmt.Errorf("the bet %s: %w", b.id, err)
	}
	settledAt, err := settlementdb.New().InsertSettlement(ctx, tx, settlementdb.InsertSettlementParams{
		BetID:         b.id,
		ResultVersion: version,
		Outcome:       string(o),
		Payout:        payout,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("settle the bet %s by version %d: %w", b.id, version, err)
	}

	eventID, err := uuid.NewV7()
	if err != nil {
		return false, fmt.Errorf("make the id of the event: %w", err)
	}
	// The entity of the event is the settlement of the bet, and its version
	// is the version of the result: a consumer that has applied a version
	// takes no older one.
	err = outbox.Add(ctx, tx, outbox.Event{
		Topic: topic,
		Key:   b.playerID.String(),
		Message: &settlementv1.BetSettled{
			Envelope: &commonv1.Envelope{
				EventId:       eventID.String(),
				EntityVersion: version,
				BrandId:       b.brandID.String(),
				OccurredAt:    timestamppb.New(settledAt),
			},
			BetId:         b.id.String(),
			PlayerId:      b.playerID.String(),
			Outcome:       o.proto(),
			TargetPayout:  payout.String(),
			ResultVersion: version,
		},
	})
	if err != nil {
		return false, err
	}
	return true, nil
}
