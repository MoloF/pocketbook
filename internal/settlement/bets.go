package settlement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settlementdb"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/money"
)

// maxCurrencyLength is the width of settlement.bets.currency, varchar(8).
const maxCurrencyLength = 8

// bets keeps the projection of the accepted bets from bet.events: the bets a
// result settles, and the void of a bet, after which no result settles it.
type bets struct {
	pool    *pgxpool.Pool
	inbox   *inbox.Inbox
	topic   string // settlement.events
	settled prometheus.Counter
	// leftOut counts a late bet left out, and logger gets its line, as in
	// the jobs of the results.
	leftOut *prometheus.CounterVec
	logger  *slog.Logger

	// afterRead is called after the row of the selection of a bet is read
	// under its lock. Nil in the service; a test holds a bet there while a
	// result comes.
	afterRead func(ctx context.Context) error
}

// Accepted keeps an accepted bet. The bet and its result meet on the row of
// its selection (DEC-100136): the row is made when it is missing and read
// FOR SHARE. A result that is writing the row is waited for and then read,
// and the bet is settled here by it; a result that comes later waits for
// this transaction, and its job finds the bet. The primary key of the
// settlements keeps the two from settling a bet twice by one version.
func (b *bets) Accepted(ctx context.Context, event *betv1.BetAccepted) error {
	in, err := readAccepted(event)
	if err != nil {
		return err
	}
	inserted, overflowed := false, int64(0)
	err = pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		inserted, overflowed = false, 0
		first, err := b.inbox.Record(ctx, tx, in.eventID)
		if err != nil || !first {
			return err
		}
		queries := settlementdb.New()
		if err := queries.InsertBet(ctx, tx, settlementdb.InsertBetParams{
			BetID:       in.bet.id,
			BrandID:     in.bet.brandID,
			PlayerID:    in.bet.playerID,
			SelectionID: in.selectionID,
			Currency:    in.currency,
			Stake:       in.bet.stake,
			Odds:        in.bet.odds,
			AcceptedAt:  in.acceptedAt,
		}); err != nil {
			return fmt.Errorf("keep the bet %s: %w", in.bet.id, err)
		}
		if err := queries.OpenSelection(ctx, tx, in.selectionID); err != nil {
			return fmt.Errorf("make the row of the selection %s: %w", in.selectionID, err)
		}
		selection, err := queries.ShareSelection(ctx, tx, in.selectionID)
		if err != nil {
			return fmt.Errorf("read the result of the selection %s: %w", in.selectionID, err)
		}
		if b.afterRead != nil {
			if err := b.afterRead(ctx); err != nil {
				return err
			}
		}
		if selection.ResultVersion == 0 {
			return nil
		}
		inserted, err = settle(ctx, tx, b.topic, in.bet, selection.ResultVersion, outcome(selection.Outcome))
		if errors.Is(err, errPayoutTooLarge) {
			// The bet is kept unsettled, as the job of its result leaves
			// it: the event is processed, not a dead letter.
			overflowed = selection.ResultVersion
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	if inserted {
		b.settled.Inc()
	}
	if overflowed != 0 {
		reportOverflow(ctx, b.logger, b.leftOut, in.bet.id, overflowed)
	}
	return nil
}

// Voided marks a bet voided: no result settles it from then on. A void of a
// bet the projection does not have changes nothing; wallet-service, which
// voided it, moves no money for a settlement after a void anyway.
func (b *bets) Voided(ctx context.Context, event *betv1.BetVoided) error {
	eventID, err := uuid.Parse(event.GetEnvelope().GetEventId())
	if err != nil || eventID == uuid.Nil {
		return fmt.Errorf("%w: event_id %q of the envelope is not a UUID", errInvalid, event.GetEnvelope().GetEventId())
	}
	betID, err := uuid.Parse(event.GetBetId())
	if err != nil || betID == uuid.Nil {
		return fmt.Errorf("%w: bet_id %q is not a UUID", errInvalid, event.GetBetId())
	}
	voidedAt := event.GetEnvelope().GetOccurredAt()
	if !voidedAt.IsValid() {
		return fmt.Errorf("%w: the void of the bet %s has no time", errInvalid, betID)
	}
	return pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		first, err := b.inbox.Record(ctx, tx, eventID)
		if err != nil || !first {
			return err
		}
		if _, err := settlementdb.New().VoidBet(ctx, tx, settlementdb.VoidBetParams{BetID: betID, VoidedAt: voidedAt.AsTime()}); err != nil {
			return fmt.Errorf("void the bet %s: %w", betID, err)
		}
		return nil
	})
}

// accepted is a BetAccepted that could be read.
type accepted struct {
	eventID     uuid.UUID
	bet         bet
	selectionID uuid.UUID
	currency    string
	acceptedAt  time.Time
}

// readAccepted reads a BetAccepted; what cannot be read is invalid.
func readAccepted(event *betv1.BetAccepted) (accepted, error) {
	var in accepted
	var err error
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", errInvalid, fmt.Sprintf(format, args...))
	}
	if in.eventID, err = uuid.Parse(event.GetEnvelope().GetEventId()); err != nil || in.eventID == uuid.Nil {
		return accepted{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	if in.bet.brandID, err = uuid.Parse(event.GetEnvelope().GetBrandId()); err != nil || in.bet.brandID == uuid.Nil {
		return accepted{}, invalid("brand_id %q is not a UUID", event.GetEnvelope().GetBrandId())
	}
	if in.bet.id, err = uuid.Parse(event.GetBetId()); err != nil || in.bet.id == uuid.Nil {
		return accepted{}, invalid("bet_id %q is not a UUID", event.GetBetId())
	}
	if in.bet.playerID, err = uuid.Parse(event.GetPlayerId()); err != nil || in.bet.playerID == uuid.Nil {
		return accepted{}, invalid("player_id %q is not a UUID", event.GetPlayerId())
	}
	// Only single bets are accepted.
	if len(event.GetSelections()) != 1 {
		return accepted{}, invalid("the bet %s has %d selections, want 1", in.bet.id, len(event.GetSelections()))
	}
	selection := event.GetSelections()[0]
	if in.selectionID, err = uuid.Parse(selection.GetSelectionId()); err != nil || in.selectionID == uuid.Nil {
		return accepted{}, invalid("the selection %q of the bet %s is not a UUID", selection.GetSelectionId(), in.bet.id)
	}
	if in.bet.odds, err = money.Parse(selection.GetOdds()); err != nil || in.bet.odds.Cmp(oddsOfOne) <= 0 {
		return accepted{}, invalid("the bet %s has the odds %q", in.bet.id, selection.GetOdds())
	}
	if in.bet.stake, err = money.Parse(event.GetStake()); err != nil || in.bet.stake.Sign() <= 0 {
		return accepted{}, invalid("the bet %s has the stake %q", in.bet.id, event.GetStake())
	}
	// A text the database cannot store would fail the insert again and
	// again instead of going to the dead-letter topic.
	if in.currency = event.GetCurrency(); in.currency == "" || len(in.currency) > maxCurrencyLength ||
		!utf8.ValidString(in.currency) || strings.Contains(in.currency, "\x00") {
		return accepted{}, invalid("the bet %s has the currency %q", in.bet.id, in.currency)
	}
	occurredAt := event.GetEnvelope().GetOccurredAt()
	if !occurredAt.IsValid() {
		return accepted{}, invalid("the bet %s has no time of acceptance", in.bet.id)
	}
	in.acceptedAt = occurredAt.AsTime()
	return in, nil
}

// oddsOfOne are odds that pay back the stake and no more: a bet is taken
// only above them.
var oddsOfOne = func() money.Amount {
	one, err := money.Parse("1")
	if err != nil {
		panic(err)
	}
	return one
}()
