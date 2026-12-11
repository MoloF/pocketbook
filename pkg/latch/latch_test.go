package latch_test

import (
	"context"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/latch"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

var theStand *standtest.Stand

// The transitions run against a real PostgreSQL: a database of the stand per
// test, under the role of a service, through PgBouncer.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Postgres: &standtest.Postgres{Service: "wallet"},
	}, func(stand *standtest.Stand) { theStand = stand }))
}

type status string

const (
	accepted status = "accepted"
	settled  status = "settled"
	voided   status = "voided"
)

func TestStatus(t *testing.T) {
	at := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	later := at.Add(time.Minute)
	tests := []struct {
		name              string
		settledAt, voided *time.Time
		want              status
	}{
		{name: "no latch set", want: accepted},
		{name: "settled", settledAt: &at, want: settled},
		{name: "voided", voided: &at, want: voided},
		{name: "voided after it was settled", settledAt: &at, voided: &later, want: voided},
		// The priority decides, not the time: void wins however the two
		// moments lie.
		{name: "voided before a settlement that came late", settledAt: &later, voided: &at, want: voided},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := latch.Status(accepted, latch.When(tt.voided, voided), latch.When(tt.settledAt, settled))
			if got != tt.want {
				t.Errorf("Status = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestTransitionNamesWhatItChanges(t *testing.T) {
	complete := latch.Transition{Table: "t", Key: "id", Latch: "settled_at", StatusColumn: "status", Status: "settled"}
	tests := []struct {
		name   string
		change func(*latch.Transition)
	}{
		{"no table", func(tr *latch.Transition) { tr.Table = "" }},
		{"no key", func(tr *latch.Transition) { tr.Key = "" }},
		{"no latch", func(tr *latch.Transition) { tr.Latch = "" }},
		{"no status column", func(tr *latch.Transition) { tr.StatusColumn = "" }},
		{"no status", func(tr *latch.Transition) { tr.Status = "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transition := complete
			tt.change(&transition)
			// The statement is refused before anything reaches a database.
			if _, err := transition.Apply(context.Background(), nil, 1); err == nil {
				t.Fatal("Apply = nil, want an error")
			}
		})
	}
}

// The table the transitions of the tests run on: a bet of MEC-BET-STATUS
// with its CHECK that keeps the status column a projection of the latches.
const createBets = `
CREATE TABLE latch_bets (
  id          int PRIMARY KEY,
  status      text NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT now(),
  settled_at  timestamptz,
  voided_at   timestamptz,
  CHECK (status = CASE WHEN voided_at IS NOT NULL THEN 'voided'
                       WHEN settled_at IS NOT NULL THEN 'settled'
                       ELSE 'accepted' END)
)`

var (
	settle = latch.Transition{Table: "latch_bets", Key: "id", Latch: "settled_at", StatusColumn: "status", Status: string(settled), Blockers: []string{"voided_at"}}
	void   = latch.Transition{Table: "latch_bets", Key: "id", Latch: "voided_at", StatusColumn: "status", Status: string(voided)}
)

func TestTransitionSetsALatchOnce(t *testing.T) {
	ctx, pool := newBets(t)
	insertBet(ctx, t, pool, 1)

	steps := []struct {
		name       string
		transition latch.Transition
		want       bool
		wantStatus status
	}{
		{"settle", settle, true, settled},
		{"settle again", settle, false, settled},
		{"void after the settlement", void, true, voided},
		{"void again", void, false, voided},
		{"settle after the void", settle, false, voided},
	}
	for _, step := range steps {
		applied, err := step.transition.Apply(ctx, pool, 1)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if applied != step.want {
			t.Errorf("%s: applied = %v, want %v", step.name, applied, step.want)
		}
		if got := statusOf(ctx, t, pool, 1); got != step.wantStatus {
			t.Errorf("%s: status = %s, want %s", step.name, got, step.wantStatus)
		}
	}

	t.Run("a row that is not there", func(t *testing.T) {
		applied, err := settle.Apply(ctx, pool, 404)
		if err != nil || applied {
			t.Errorf("Apply = %v, %v; want false, nil", applied, err)
		}
	})
}

// MEC-BET-STATUS: the transitions of a bet in any order and with repeats
// give one final status.
func TestTransitionsInAnyOrderEndTheSame(t *testing.T) {
	ctx, pool := newBets(t)
	for id := 1; id <= 50; id++ {
		insertBet(ctx, t, pool, id)
		var transitions []latch.Transition
		for range 1 + rand.IntN(3) {
			transitions = append(transitions, settle)
		}
		voids := rand.IntN(3)
		for range voids {
			transitions = append(transitions, void)
		}
		rand.Shuffle(len(transitions), func(i, j int) { transitions[i], transitions[j] = transitions[j], transitions[i] })
		for _, transition := range transitions {
			if _, err := transition.Apply(ctx, pool, id); err != nil {
				t.Fatal(err)
			}
		}
		want := settled
		if voids > 0 {
			want = voided
		}
		if got := statusOf(ctx, t, pool, id); got != want {
			t.Errorf("bet %d after %d transitions: status = %s, want %s", id, len(transitions), got, want)
		}
	}
}

// A transition whose key matches several rows changes them all in the
// database, and the caller has to roll back: Apply says so.
func TestTransitionOfAKeyThatIsNoKeyFails(t *testing.T) {
	ctx, pool := newBets(t)
	insertBet(ctx, t, pool, 1)
	insertBet(ctx, t, pool, 2)
	byStatus := settle
	byStatus.Key = "status"
	if _, err := byStatus.Apply(ctx, pool, string(accepted)); err == nil || !strings.Contains(err.Error(), "2 rows changed") {
		t.Errorf("Apply = %v, want the two rows named", err)
	}
}

func newBets(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	pool, err := pgxpool.New(ctx, theStand.NewDatabase(ctx, t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, createBets); err != nil {
		t.Fatal(err)
	}
	return ctx, pool
}

func insertBet(ctx context.Context, t *testing.T, pool *pgxpool.Pool, id int) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO latch_bets (id, status) VALUES ($1, 'accepted')`, id); err != nil {
		t.Fatal(err)
	}
}

func statusOf(ctx context.Context, t *testing.T, pool *pgxpool.Pool, id int) status {
	t.Helper()
	var got string
	if err := pool.QueryRow(ctx, `SELECT status FROM latch_bets WHERE id = $1`, id).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return status(got)
}
