package player

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// waitDeadline bounds every wait of these tests for the database to reach
// a state; the state comes in milliseconds, the deadline is only for a test
// that would otherwise hang.
const waitDeadline = 30 * time.Second

// waitForLockWaits polls pg_stat_activity until at least n sessions of the
// database of the test wait for a lock.
func (f *fixture) waitForLockWaits(n int) {
	f.t.Helper()
	for deadline := time.Now().Add(waitDeadline); ; time.Sleep(10 * time.Millisecond) {
		var waiting int
		err := f.pool.QueryRow(f.ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		if err != nil {
			f.t.Fatal(err)
		}
		if waiting >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("%d sessions wait for a lock after %s, want %d", waiting, waitDeadline, n)
		}
	}
}

// T-0015 AC-02: two registrations of one email in one brand that run at the
// same time let one player in. The test holds the table of the outbox, so
// the first Register stops at its last statement with its rows written and
// not committed; the second, the same address written another way, comes
// while the first is open. The unique index of the blind index makes it
// wait for the first and refuses it EMAIL_TAKEN once the first commits: a
// look for the address before the insert would see nothing uncommitted and
// let both in.
func TestTwoRegistrationsOfOneEmailLetOneIn(t *testing.T) {
	f := newFixture(t)
	gate, err := f.pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gate.Rollback(context.Background()) }()
	if _, err := gate.Exec(f.ctx, `LOCK TABLE outbox_events IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}

	email := marker("race") + "@example.test"
	first, second := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	type result struct {
		player uuid.UUID
		err    error
	}
	results := make(chan result, 2)
	register := func(player uuid.UUID, email string) {
		_, err := f.service.Register(f.ctx, &playerv1.RegisterRequest{
			IdempotencyKey: newKey(),
			BrandId:        f.brand.String(), PlayerId: player.String(), FullName: marker("name"), Email: email, Currency: "USD",
		})
		results <- result{player, err}
	}
	go register(first, email)
	f.waitForLockWaits(1)
	go register(second, " "+strings.ToUpper(email))
	f.waitForLockWaits(2)
	if err := gate.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}

	got := map[uuid.UUID]error{}
	for range 2 {
		r := <-results
		got[r.player] = r.err
	}
	if got[first] != nil {
		t.Fatalf("the first registration: %v", got[first])
	}
	if code, reason := codeAndReason(got[second]); code != codes.AlreadyExists || reason != ReasonEmailTaken {
		t.Fatalf("the second registration of the email = %v, want ALREADY_EXISTS %s", got[second], ReasonEmailTaken)
	}
	var players, indexed int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.players WHERE brand_id = $1`, f.brand).Scan(&players); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.player_index WHERE brand_id = $1`, f.brand).Scan(&indexed); err != nil {
		t.Fatal(err)
	}
	if players != 1 || indexed != 1 || len(f.events(second)) != 0 {
		t.Fatalf("the brand has %d players and %d indexes, the second %d events; want 1, 1 and none", players, indexed, len(f.events(second)))
	}
}

// The calls that work on the database at once are PLAYER_MAX_IN_FLIGHT at
// the most: a call above them waits for its turn within its deadline and
// takes no connection. With one turn, a read held in its transaction keeps
// a second read out of the database until the deadline of the second ends
// it; the first one then finishes.
func TestACallAboveItsTurnsWaitsOutsideTheDatabase(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	service := NewService(f.pool, f.keys, playersTopic, []string{"USD"}, 1)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	var released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	// A failure lets the first call go too, or the pool would wait for it.
	defer letGo()
	service.beforeAudit = func(ctx context.Context) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	request := &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}
	first := make(chan error, 1)
	go func() {
		_, err := service.GetProfile(f.ctx, request)
		first <- err
	}()
	<-entered

	// The second call has a deadline of a second, which it spends waiting
	// for its turn: however long it is, the turn is never free before it.
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	if _, err := service.GetProfile(ctx, request); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("a second call while the one turn is taken = %v, want DEADLINE_EXCEEDED", err)
	}
	select {
	case <-entered:
		t.Fatal("a second call reached the database while the one turn was taken")
	default:
	}
	letGo()
	if err := <-first; err != nil {
		t.Fatalf("the first call: %v", err)
	}
}

// T-0015 AC-06: the row of the journal is written in the transaction that
// read the profile (DEC-100142), not in one of its own after it. When the
// row is about to be written, the one other session of the database in a
// transaction is that of the read, and the last statement it ran is the
// read of the profile.
func TestTheJournalIsWrittenInTheTransactionOfTheRead(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	var open []string
	f.service.beforeAudit = func(context.Context) error {
		rows, err := f.pool.Query(f.ctx, `
			SELECT query FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'idle in transaction' AND pid <> pg_backend_pid()`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var query string
			if err := rows.Scan(&query); err != nil {
				return err
			}
			open = append(open, query)
		}
		return rows.Err()
	}
	if _, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}
	if len(open) != 1 || !strings.Contains(open[0], "-- name: GetProfile") {
		t.Fatalf("when the row of the journal is written, the transactions open ran last %q; want the one that read the profile", open)
	}
}
