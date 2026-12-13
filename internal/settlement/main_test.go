package settlement

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/pkg/inbox"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The tests of settlement-service run its handlers on a database of the
// stand built by the whole history of the service and reached through
// PgBouncer, and the whole service against a Kafka broker of their own.

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// testTimeout is the deadline of the context every test works under.
const testTimeout = 2 * time.Minute

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "settlement",
			Histories: standtest.ServiceHistories("settlement", "inbox", "outbox"),
		},
		Kafka: true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// fixture is one database with the two handlers of the service on it.
type fixture struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	results *results
	bets    *bets
	brand   uuid.UUID
}

// pageSize is the size of a page of a job in the tests: small, so that a few
// bets take several pages.
const pageSize = 4

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)

	config, err := pgxpool.ParseConfig(theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 10
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	settled := prometheus.NewCounter(prometheus.CounterOpts{Name: "settled"})
	leftOut := newLeftOutCounter()
	resultsInbox, err := inbox.New("settlement-results")
	if err != nil {
		t.Fatal(err)
	}
	betsInbox, err := inbox.New("settlement-bets")
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{
		t: t, ctx: ctx, pool: pool,
		results: &results{pool: pool, inbox: resultsInbox, topic: "settlement.events", pageSize: pageSize, logger: logger, watchdog: watchdog, settled: settled, leftOut: leftOut},
		bets:    &bets{pool: pool, inbox: betsInbox, topic: "settlement.events", settled: settled, leftOut: leftOut, logger: logger},
		brand:   uuid.Must(uuid.NewV7()),
	}
}

// acceptedEvent is a BetAccepted of a new bet of a new player on the
// selection.
func (f *fixture) acceptedEvent(selection uuid.UUID, stake, odds string) *betv1.BetAccepted {
	return &betv1.BetAccepted{
		Envelope:   &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:      uuid.Must(uuid.NewV7()).String(),
		PlayerId:   uuid.Must(uuid.NewV7()).String(),
		Selections: []*betv1.BetSelection{{SelectionId: selection.String(), Odds: odds, OddsVersion: 1}},
		Stake:      stake,
		Currency:   "USD",
	}
}

// accept applies a BetAccepted of a new bet and returns it.
func (f *fixture) accept(selection uuid.UUID, stake, odds string) *betv1.BetAccepted {
	f.t.Helper()
	event := f.acceptedEvent(selection, stake, odds)
	if err := f.bets.Accepted(f.ctx, event); err != nil {
		f.t.Fatal(err)
	}
	return event
}

// market is a market of a match with its selections.
type market struct {
	match, id  uuid.UUID
	selections []uuid.UUID
}

func newMarket(selections int) market {
	m := market{match: uuid.Must(uuid.NewV7()), id: uuid.Must(uuid.NewV7())}
	for range selections {
		m.selections = append(m.selections, uuid.Must(uuid.NewV7()))
	}
	return m
}

// result is a ResultReported of the market by a version, the outcomes in the
// order of its selections, under an event id of its own.
func (m market) result(version int64, outcomes ...commonv1.Outcome) *feedv1.ResultReported {
	event := &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.Now()},
		EventId:  m.match.String(),
		MarketId: m.id.String(),
	}
	for i, o := range outcomes {
		event.Results = append(event.Results, &feedv1.ResultReported_SelectionResult{SelectionId: m.selections[i].String(), Outcome: o})
	}
	return event
}

// settledEvents decodes the BetSettled in the outbox, in their order.
func (f *fixture) settledEvents() []*settlementv1.BetSettled {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox_events WHERE event_type = 'pocketbook.settlement.v1.BetSettled' ORDER BY seq`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var events []*settlementv1.BetSettled
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			f.t.Fatal(err)
		}
		event := &settlementv1.BetSettled{}
		if err := proto.Unmarshal(payload, event); err != nil {
			f.t.Fatal(err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return events
}

// settledByBet groups the BetSettled by bet: "version outcome payout" each.
func (f *fixture) settledByBet() map[string][]string {
	f.t.Helper()
	byBet := map[string][]string{}
	for _, event := range f.settledEvents() {
		byBet[event.GetBetId()] = append(byBet[event.GetBetId()],
			formatSettled(event.GetResultVersion(), event.GetOutcome(), event.GetTargetPayout()))
	}
	return byBet
}

func formatSettled(version int64, o commonv1.Outcome, payout string) string {
	return fmt.Sprintf("v%d %s %s", version, o, payout)
}

func (f *fixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, query, args...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
	return n
}
