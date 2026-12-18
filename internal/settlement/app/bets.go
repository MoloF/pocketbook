package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store"
	"github.com/MoloF/pocketbook/pkg/inbox"
)

// Bets keeps the projection of the accepted bets from bet.events: the bets
// a result settles, and the void after which no result settles a bet.
type Bets struct {
	pool    *pgxpool.Pool
	inbox   *inbox.Inbox
	settler *Settler

	// afterRead is nil in the service. A test holds a bet there, after its
	// selection's row is read under the lock, while a result comes.
	afterRead func(ctx context.Context) error
}

// NewBets returns the bets' scenario. group is bet.events' consumer group,
// which the inbox keeps its rows under.
func NewBets(pool *pgxpool.Pool, settler *Settler, group string) (*Bets, error) {
	in, err := inbox.New(group)
	if err != nil {
		return nil, err
	}
	return &Bets{pool: pool, inbox: in, settler: settler}, nil
}

// Collectors returns the inbox's metrics, for Telemetry.Register.
func (b *Bets) Collectors() []prometheus.Collector {
	return b.inbox.Collectors()
}

// Accepted keeps an accepted bet. The bet and its result meet on its
// selection's row: the row is made when it is missing and read FOR SHARE. A
// result that is writing the row is waited for and then read, and the bet
// is settled here by it; a result that comes later waits for this
// transaction, and its job finds the bet. The settlements' primary key
// keeps the two from settling a bet twice by one version.
func (b *Bets) Accepted(ctx context.Context, event *betv1.BetAccepted) error {
	in, err := settle.ReadAccepted(event)
	if err != nil {
		return err
	}
	var late lateSettlement
	err = pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		late = lateSettlement{}
		first, err := b.inbox.Record(ctx, tx, in.EventID.UUID)
		if err != nil || !first {
			return err
		}
		late, err = b.keep(ctx, tx, in)
		return err
	})
	if err != nil {
		return err
	}
	if late.inserted {
		b.settler.count(1)
	}
	if late.leftOutBy != 0 {
		b.settler.leaveOut(ctx, in.Bet.ID, late.leftOutBy)
	}
	return nil
}

// lateSettlement is what a bet whose result came first got on arrival.
type lateSettlement struct {
	// inserted is true when the bet's settlement was written.
	inserted bool
	// leftOutBy is the version that left the bet out, its payout too large.
	leftOutBy int64
}

// keep keeps the bet in tx, and settles it when its selection's row carries
// a result already.
func (b *Bets) keep(ctx context.Context, tx pgx.Tx, in settle.Accepted) (lateSettlement, error) {
	if err := store.InsertBet(ctx, tx, in); err != nil {
		return lateSettlement{}, fmt.Errorf("keep the bet %s: %w", in.Bet.ID, err)
	}
	if err := store.OpenSelection(ctx, tx, in.SelectionID); err != nil {
		return lateSettlement{}, fmt.Errorf("make the row of the selection %s: %w", in.SelectionID, err)
	}
	version, outcome, err := store.ShareSelection(ctx, tx, in.SelectionID)
	if err != nil {
		return lateSettlement{}, fmt.Errorf("read the result of the selection %s: %w", in.SelectionID, err)
	}
	if b.afterRead != nil {
		if err := b.afterRead(ctx); err != nil {
			return lateSettlement{}, err
		}
	}
	if version == 0 {
		return lateSettlement{}, nil
	}
	inserted, err := b.settler.settleBet(ctx, tx, in.Bet, version, outcome)
	if errors.Is(err, settle.ErrPayoutTooLarge) {
		// The bet is kept unsettled, as its result's job leaves it: the
		// event is processed, not a dead letter.
		return lateSettlement{leftOutBy: version}, nil
	}
	return lateSettlement{inserted: inserted}, err
}

// Voided marks a bet voided: no result settles it from then on. A void of a
// bet the projection does not have changes nothing: wallet-service, which
// voided the bet, moves no money for a settlement after a void anyway.
func (b *Bets) Voided(ctx context.Context, event *betv1.BetVoided) error {
	voided, err := settle.ReadVoided(event)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, b.pool, func(tx pgx.Tx) error {
		first, err := b.inbox.Record(ctx, tx, voided.EventID.UUID)
		if err != nil || !first {
			return err
		}
		if err := store.VoidBet(ctx, tx, voided); err != nil {
			return fmt.Errorf("void the bet %s: %w", voided.BetID, err)
		}
		return nil
	})
}
