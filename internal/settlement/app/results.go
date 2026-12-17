package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settle"
	"github.com/MoloF/pocketbook/internal/settlement/store"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogPage is the loop the jobs' pages are watched under.
const watchdogPage = "settlement-batch"

// pageTimeout bounds a page: its select, its inserts and its events, in one
// transaction. The watchdog reports a page pageTimeout and its grace after
// it began, so a page its context cuts off on time is no stall, and one
// that does not return when its context ends, held by a driver or a lock
// that does not let go, is.
const pageTimeout = 10 * time.Second

// Results settles a market's bets by a version of its result: it keeps the
// result, writes it on its selections' rows, and then settles the accepted
// bets of those selections a page at a time, a transaction a page.
type Results struct {
	pool     *pgxpool.Pool
	inbox    *inbox.Inbox
	settler  *Settler
	pageSize int
	watchdog *obs.Watchdog
	// pageTimeout is a page's time; zero is the constant pageTimeout.
	pageTimeout time.Duration

	// The hooks are nil in the service. A test holds the rows of the
	// selections in afterKeep while a bet comes, hangs a page in inPage
	// and cuts a job in afterPage, after a page has committed.
	afterKeep func(ctx context.Context) error
	inPage    func(ctx context.Context) error
	afterPage func(ctx context.Context) error
}

// NewResults returns the results' scenario. group is feed.results' consumer
// group, which the inbox keeps its rows under.
func NewResults(pool *pgxpool.Pool, settler *Settler, group string, pageSize int, watchdog *obs.Watchdog) (*Results, error) {
	in, err := inbox.New(group)
	if err != nil {
		return nil, err
	}
	return &Results{pool: pool, inbox: in, settler: settler, pageSize: pageSize, watchdog: watchdog}, nil
}

// Collectors returns the inbox's metrics, for Telemetry.Register.
func (r *Results) Collectors() []prometheus.Collector {
	return r.inbox.Collectors()
}

// Apply processes one version of a market's result. A version older than
// the one kept changes nothing. The same version again carries on with its
// job, which a delivery cut short may have left unfinished; with other
// outcomes than the ones kept it can never be applied. A new version is kept
// with its job, and its job settles every accepted bet of the market by it.
//
// An error wrapping settle.ErrInvalid is for the dead-letter topic; any
// other one is temporary, and the message comes again: the job goes on from
// the last page that committed.
func (r *Results) Apply(ctx context.Context, event *feedv1.ResultReported) error {
	res, err := settle.ReadResult(event)
	if err != nil {
		return err
	}
	var run bool
	err = pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var err error
		run, err = r.keep(ctx, tx, res)
		return err
	})
	if err != nil || !run {
		return err
	}
	return r.runJob(ctx, res.MarketID, res.Version)
}

// keep keeps the version in tx and tells whether its job is to run.
func (r *Results) keep(ctx context.Context, tx pgx.Tx, res settle.Result) (run bool, err error) {
	// The inbox row is only a record here: a repeat of the event finds its
	// version kept and carries on with its job, as a copy from the feed
	// would.
	if _, err := r.inbox.Record(ctx, tx, res.EventID); err != nil {
		return false, err
	}
	latest, err := store.LatestVersion(ctx, tx, res.MarketID)
	if err != nil {
		return false, fmt.Errorf("read the latest result of the market %s: %w", res.MarketID, err)
	}
	switch {
	case res.Version < latest:
		return false, nil
	case res.Version == latest:
		return true, checkRepeat(ctx, tx, res)
	}
	if err := writeVersion(ctx, tx, res); err != nil {
		return false, err
	}
	if r.afterKeep != nil {
		if err := r.afterKeep(ctx); err != nil {
			return false, err
		}
	}
	return true, nil
}

// checkRepeat checks a version that comes again against the outcomes the
// rows of its selections carry.
func checkRepeat(ctx context.Context, tx pgx.Tx, res settle.Result) error {
	ids := make([]uuid.UUID, 0, len(res.Selections))
	for id := range res.Selections {
		ids = append(ids, id)
	}
	kept, err := store.SelectionResults(ctx, tx, ids)
	if err != nil {
		return fmt.Errorf("read the results of the selections of the market %s: %w", res.MarketID, err)
	}
	return res.CheckRepeat(kept)
}

// writeVersion writes a new version on its results row and on its
// selections' rows.
func writeVersion(ctx context.Context, tx pgx.Tx, res settle.Result) error {
	if err := store.InsertResult(ctx, tx, res); err != nil {
		return fmt.Errorf("keep version %d of the result of the market %s: %w", res.Version, res.MarketID, err)
	}
	// The rows are locked in the order of their ids, the same in every
	// transaction that writes several of them.
	byID := func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }
	for _, selection := range slices.SortedFunc(maps.Keys(res.Selections), byID) {
		if err := store.WriteSelection(ctx, tx, res.MarketID, res.Version, selection, res.Selections[selection]); err != nil {
			return fmt.Errorf("write the result on the selection %s: %w", selection, err)
		}
	}
	return nil
}

// runJob settles the market's bets by the version, a page at a time, until
// a page comes back short.
func (r *Results) runJob(ctx context.Context, marketID uuid.UUID, version int64) error {
	for {
		done, err := r.page(ctx, marketID, version)
		if err != nil || done {
			return err
		}
		if r.afterPage != nil {
			if err := r.afterPage(ctx); err != nil {
				return err
			}
		}
	}
}

// pageTally is what a page did.
type pageTally struct {
	// done is true when the job has no bet left.
	done    bool
	settled int
	leftOut []uuid.UUID
}

// page settles one page of bets and moves the job's cursor past it, in one
// transaction: a page is settled whole or not at all, and a job cut off goes
// on after the last page that committed.
func (r *Results) page(ctx context.Context, marketID uuid.UUID, version int64) (done bool, err error) {
	timeout := r.pageTimeout
	if timeout == 0 {
		timeout = pageTimeout
	}
	end := r.watchdog.Begin(watchdogPage, timeout)
	defer end()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var p pageTally
	err = pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var err error
		p, err = r.settlePage(ctx, tx, marketID, version)
		return err
	})
	if err != nil {
		return false, err
	}
	// Counted and written down once the page has committed, so that a page
	// tried again counts nothing twice.
	r.settler.count(p.settled)
	for _, id := range p.leftOut {
		r.settler.leaveOut(ctx, id, version)
	}
	return p.done, nil
}

// settlePage reads the job in tx, settles the next page of its bets and
// moves the job on.
func (r *Results) settlePage(ctx context.Context, tx pgx.Tx, marketID uuid.UUID, version int64) (pageTally, error) {
	job, err := store.GetJob(ctx, tx, marketID, version)
	if err != nil {
		return pageTally{}, fmt.Errorf("read the job of version %d of the market %s: %w", version, marketID, err)
	}
	if job.Done {
		return pageTally{done: true}, nil
	}
	bets, err := store.BetsToSettle(ctx, tx, marketID, version, job.After, r.pageSize)
	if err != nil {
		return pageTally{}, fmt.Errorf("read a page of the bets of the market %s: %w", marketID, err)
	}
	p, err := r.settleBets(ctx, tx, bets, version)
	if err != nil {
		return pageTally{}, err
	}
	if r.inPage != nil {
		if err := r.inPage(ctx); err != nil {
			return pageTally{}, err
		}
	}
	p.done = len(bets) < r.pageSize
	if err := moveJob(ctx, tx, marketID, version, bets, p.done); err != nil {
		return pageTally{}, err
	}
	return p, nil
}

// settleBets settles the page's bets and leaves out those whose payout no
// column holds.
func (r *Results) settleBets(ctx context.Context, tx pgx.Tx, bets []store.PageBet, version int64) (pageTally, error) {
	var p pageTally
	for _, b := range bets {
		inserted, err := r.settler.settleBet(ctx, tx, b.Bet, version, b.Outcome)
		if errors.Is(err, settle.ErrPayoutTooLarge) {
			p.leftOut = append(p.leftOut, b.Bet.ID)
			continue
		}
		if err != nil {
			return pageTally{}, err
		}
		if inserted {
			p.settled++
		}
	}
	return p, nil
}

// moveJob moves the job's cursor past the page's last bet, and sets the
// job's done_at once a page comes back short.
func moveJob(ctx context.Context, tx pgx.Tx, marketID uuid.UUID, version int64, bets []store.PageBet, done bool) error {
	if len(bets) > 0 {
		last := bets[len(bets)-1]
		if err := store.AdvanceJob(ctx, tx, marketID, version, store.Cursor{SelectionID: last.SelectionID, BetID: last.Bet.ID}); err != nil {
			return fmt.Errorf("move the job of the market %s on: %w", marketID, err)
		}
	}
	if !done {
		return nil
	}
	if err := store.FinishJob(ctx, tx, marketID, version); err != nil {
		return fmt.Errorf("finish the job of the market %s: %w", marketID, err)
	}
	return nil
}
