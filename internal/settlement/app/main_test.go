package app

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
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The scenarios run on a stand database built by settlement-service's whole
// migration history and reached through PgBouncer; the test hands them the
// events the consumers would.

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../../.."

// testTimeout bounds the context every test works under.
const testTimeout = 2 * time.Minute

// pageSize is small, so that a few bets take several pages.
const pageSize = 4

const (
	win  = commonv1.Outcome_OUTCOME_WIN
	lose = commonv1.Outcome_OUTCOME_LOSE
	void = commonv1.Outcome_OUTCOME_VOID
)

var theStand *standtest.Stand

// discard is the logger of the scenarios under test.
var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{
			Service:   "settlement",
			Histories: standtest.ServiceHistories("settlement", "inbox", "outbox"),
		},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// fixture is one database with both scenarios on it.
type fixture struct {
	t       *testing.T
	ctx     context.Context
	pool    *pgxpool.Pool
	settler *Settler
	results *Results
	bets    *Bets
	brand   uuid.UUID
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)

	pool := theStand.NewPool(ctx, t, 10)
	watchdog, err := obs.NewWatchdog(discard, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	settler := NewSettler("settlement.events", discard)
	results, err := NewResults(pool, settler, "settlement-results", pageSize, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	bets, err := NewBets(pool, settler, "settlement-bets")
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, ctx: ctx, pool: pool, settler: settler, results: results, bets: bets, brand: uuid.Must(uuid.NewV7())}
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

// voided is a BetVoided of the bet.
func (f *fixture) voided(bet *betv1.BetAccepted) *betv1.BetVoided {
	return &betv1.BetVoided{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 2, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:    bet.GetBetId(),
		PlayerId: bet.GetPlayerId(),
	}
}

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

// result is a ResultReported of the market by a version, the outcomes in
// its selections' order, under an event id of its own.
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

// wantSettled fails the test unless each bet has the settlements, in their
// order.
func (f *fixture) wantSettled(want map[string][]string) {
	f.t.Helper()
	got := f.settledByBet()
	for bet, settled := range want {
		if fmt.Sprint(got[bet]) != fmt.Sprint(settled) {
			f.t.Errorf("the bet %s: %v, want %v", bet, got[bet], settled)
		}
	}
}

// wantCounted fails the test unless settlement_bets_settled_total is n.
func (f *fixture) wantCounted(n int, when string) {
	f.t.Helper()
	if got := testutil.ToFloat64(f.settler.settled); got != float64(n) {
		f.t.Errorf("settlement_bets_settled_total = %v %s, want %d", got, when, n)
	}
}

// wantNothingWritten fails the test unless the scenarios have written no row
// at all.
func (f *fixture) wantNothingWritten() {
	f.t.Helper()
	for _, table := range []string{"inbox", "settlement.results", "settlement.selections", "settlement.bets", "outbox_events"} {
		if n := f.count(`SELECT count(*) FROM ` + table); n != 0 {
			f.t.Errorf("%d rows in %s, want none", n, table)
		}
	}
}

func (f *fixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, query, args...).Scan(&n); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
	return n
}
