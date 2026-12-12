package settlement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	"github.com/MoloF/pocketbook/internal/settlement/settlementdb"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogPage is the name the pages of the jobs are watched under.
const watchdogPage = "settlement-batch"

// pageTimeout is the time one page of a job has: its select, its inserts and
// its events, in one transaction. The page is watched under the same time:
// the watchdog reports it pageTimeout and its grace after it began, so a
// page cut off by its context on time is no stall, and one that did not
// return when its context ended, a driver or a lock that does not let go,
// is.
const pageTimeout = 10 * time.Second

// results settles the bets of a market by a version of its result
// (MEC-SETTLEMENT): it keeps the result, writes it on the rows of its
// selections, and then settles the accepted bets of those selections a page
// at a time, a transaction a page.
type results struct {
	pool     *pgxpool.Pool
	inbox    *inbox.Inbox
	topic    string // settlement.events
	pageSize int
	// pageTimeout is the time of a page; zero is the constant pageTimeout.
	pageTimeout time.Duration
	logger      *slog.Logger
	watchdog    *obs.Watchdog

	// settled counts the BetSettled written, by the jobs and by the
	// handler of the late bets: settlement_bets_settled_total. leftOut
	// counts the bets left out, settlement_bets_left_out_total; logger gets
	// a line for each of them.
	settled prometheus.Counter
	leftOut *prometheus.CounterVec

	// afterPage is called after every page that committed. Nil in the
	// service; a test cuts a job there to see it carried on.
	afterPage func(ctx context.Context) error
	// inPage is called in the transaction of every page, after its bets are
	// settled. Nil in the service; a test hangs a page there.
	inPage func(ctx context.Context) error
	// afterKeep is called in the transaction that keeps a new version,
	// after it has written the rows of the selections. Nil in the service;
	// a test holds the rows there while a bet comes.
	afterKeep func(ctx context.Context) error
}

// result is a ResultReported that could be read.
type result struct {
	eventID    uuid.UUID
	matchID    uuid.UUID
	marketID   uuid.UUID
	version    int64
	selections map[uuid.UUID]outcome
}

// Apply processes one version of the result of a market. A version older
// than the one kept changes nothing. The same version again carries on with
// its job, which a delivery cut short may have left unfinished; with other
// outcomes than the ones kept it can never be applied. A new version is kept
// with its job, and its job settles every accepted bet of the market by it.
//
// An error wrapping errInvalid is for the dead-letter topic; any other one
// is temporary, and the message comes again: the job goes on from the last
// page that committed.
func (r *results) Apply(ctx context.Context, event *feedv1.ResultReported) error {
	res, err := readResult(event)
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
	return r.runJob(ctx, res.marketID, res.version)
}

// keep keeps the version of the result in tx and tells whether its job is to
// run.
func (r *results) keep(ctx context.Context, tx pgx.Tx, res result) (run bool, err error) {
	// The row of the inbox is only a record here: a repeat of the event
	// finds its version kept and carries on with its job like a copy of the
	// event from the feed would.
	if _, err := r.inbox.Record(ctx, tx, res.eventID); err != nil {
		return false, err
	}
	queries := settlementdb.New()
	latest, err := queries.LatestResultVersion(ctx, tx, res.marketID)
	if err != nil {
		return false, fmt.Errorf("read the latest result of the market %s: %w", res.marketID, err)
	}
	switch {
	case res.version < latest:
		return false, nil
	case res.version == latest:
		return true, r.sameOutcomes(ctx, tx, res)
	}

	if _, err := queries.InsertResult(ctx, tx, settlementdb.InsertResultParams{
		MarketID: res.marketID,
		Version:  res.version,
		EventID:  res.matchID,
	}); err != nil {
		return false, fmt.Errorf("keep version %d of the result of the market %s: %w", res.version, res.marketID, err)
	}
	// The rows are locked in the order of their ids, the same in every
	// transaction that writes several of them.
	for _, selection := range slices.SortedFunc(maps.Keys(res.selections), func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }) {
		err := queries.ApplySelectionResult(ctx, tx, settlementdb.ApplySelectionResultParams{
			SelectionID:   selection,
			MarketID:      res.marketID,
			ResultVersion: res.version,
			Outcome:       string(res.selections[selection]),
		})
		if err != nil {
			return false, fmt.Errorf("write the result on the selection %s: %w", selection, err)
		}
	}
	if r.afterKeep != nil {
		if err := r.afterKeep(ctx); err != nil {
			return false, err
		}
	}
	return true, nil
}

// sameOutcomes returns errInvalid when a version that is kept already comes
// with other outcomes: the feed has two results under one version, and
// neither may be chosen silently.
func (r *results) sameOutcomes(ctx context.Context, tx pgx.Tx, res result) error {
	ids := make([]uuid.UUID, 0, len(res.selections))
	for id := range res.selections {
		ids = append(ids, id)
	}
	kept, err := settlementdb.New().ListSelectionResults(ctx, tx, ids)
	if err != nil {
		return fmt.Errorf("read the results of the selections of the market %s: %w", res.marketID, err)
	}
	for _, row := range kept {
		// A selection a later version has moved on is not compared.
		if row.ResultVersion == res.version && outcome(row.Outcome) != res.selections[row.SelectionID] {
			return fmt.Errorf("%w: version %d of the result of the market %s comes again with %s for the selection %s, kept with %s",
				errInvalid, res.version, res.marketID, res.selections[row.SelectionID], row.SelectionID, row.Outcome)
		}
	}
	return nil
}

// runJob settles the bets of the market by the version, a page at a time,
// until a page comes back short.
func (r *results) runJob(ctx context.Context, marketID uuid.UUID, version int64) error {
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

// page settles one page of bets and moves the cursor of the job past it, in
// one transaction: a page is settled whole or not at all, and a job cut off
// goes on after the last page that committed. done is true when the job has
// no bet left.
func (r *results) page(ctx context.Context, marketID uuid.UUID, version int64) (done bool, err error) {
	timeout := r.pageTimeout
	if timeout == 0 {
		timeout = pageTimeout
	}
	end := r.watchdog.Begin(watchdogPage, timeout)
	defer end()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	settled := 0
	// The bets of the page left out: counted and written down once the page
	// has committed, so that a page tried again does not count them twice.
	var overflowed []uuid.UUID
	err = pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		settled, done, overflowed = 0, false, nil
		queries := settlementdb.New()
		job, err := queries.GetJob(ctx, tx, settlementdb.GetJobParams{MarketID: marketID, Version: version})
		if err != nil {
			return fmt.Errorf("read the job of version %d of the market %s: %w", version, marketID, err)
		}
		if job.DoneAt != nil {
			done = true
			return nil
		}
		// The first page starts before every bet: no id is the zero UUID.
		bets, err := queries.ListBetsToSettle(ctx, tx, settlementdb.ListBetsToSettleParams{
			MarketID:         marketID,
			Version:          version,
			AfterSelectionID: job.AfterSelectionID.UUID,
			AfterBetID:       job.AfterBetID.UUID,
			PageSize:         int32(r.pageSize),
		})
		if err != nil {
			return fmt.Errorf("read a page of the bets of the market %s: %w", marketID, err)
		}
		for _, row := range bets {
			b := bet{id: row.BetID, brandID: row.BrandID, playerID: row.PlayerID, stake: row.Stake, odds: row.Odds}
			inserted, err := settle(ctx, tx, r.topic, b, version, outcome(row.Outcome))
			if errors.Is(err, errPayoutTooLarge) {
				overflowed = append(overflowed, b.id)
				continue
			}
			if err != nil {
				return err
			}
			if inserted {
				settled++
			}
		}
		if r.inPage != nil {
			if err := r.inPage(ctx); err != nil {
				return err
			}
		}
		if len(bets) > 0 {
			last := bets[len(bets)-1]
			err := queries.AdvanceJob(ctx, tx, settlementdb.AdvanceJobParams{
				MarketID: marketID, Version: version,
				AfterSelectionID: uuid.NullUUID{UUID: last.SelectionID, Valid: true},
				AfterBetID:       uuid.NullUUID{UUID: last.BetID, Valid: true},
			})
			if err != nil {
				return fmt.Errorf("move the job of the market %s on: %w", marketID, err)
			}
		}
		if len(bets) < r.pageSize {
			done = true
			if err := queries.FinishJob(ctx, tx, settlementdb.FinishJobParams{MarketID: marketID, Version: version}); err != nil {
				return fmt.Errorf("finish the job of the market %s: %w", marketID, err)
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	r.settled.Add(float64(settled))
	for _, id := range overflowed {
		reportOverflow(ctx, r.logger, r.leftOut, id, version)
	}
	return done, nil
}

// readResult reads a ResultReported; what cannot be read is invalid.
func readResult(event *feedv1.ResultReported) (result, error) {
	var res result
	var err error
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", errInvalid, fmt.Sprintf(format, args...))
	}
	if res.eventID, err = uuid.Parse(event.GetEnvelope().GetEventId()); err != nil || res.eventID == uuid.Nil {
		return result{}, invalid("event_id %q of the envelope is not a UUID", event.GetEnvelope().GetEventId())
	}
	if res.matchID, err = uuid.Parse(event.GetEventId()); err != nil || res.matchID == uuid.Nil {
		return result{}, invalid("the match %q is not a UUID", event.GetEventId())
	}
	if res.marketID, err = uuid.Parse(event.GetMarketId()); err != nil || res.marketID == uuid.Nil {
		return result{}, invalid("the market %q is not a UUID", event.GetMarketId())
	}
	if res.version = event.GetEnvelope().GetEntityVersion(); res.version < 1 {
		return result{}, invalid("the result of the market %s has version %d, versions start at 1", res.marketID, res.version)
	}
	if len(event.GetResults()) == 0 {
		return result{}, invalid("the result of the market %s names no selection", res.marketID)
	}
	res.selections = make(map[uuid.UUID]outcome, len(event.GetResults()))
	for _, s := range event.GetResults() {
		id, err := uuid.Parse(s.GetSelectionId())
		if err != nil || id == uuid.Nil {
			return result{}, invalid("the selection %q of the market %s is not a UUID", s.GetSelectionId(), res.marketID)
		}
		o, known := outcomeOf(s.GetOutcome())
		if !known {
			return result{}, invalid("the selection %s of the market %s has the outcome %s", id, res.marketID, s.GetOutcome())
		}
		if _, twice := res.selections[id]; twice {
			return result{}, invalid("the result of the market %s names the selection %s twice", res.marketID, id)
		}
		res.selections[id] = o
	}
	return res, nil
}

// isInvalid tells whether err is for the dead-letter topic.
func isInvalid(err error) bool {
	return errors.Is(err, errInvalid)
}
