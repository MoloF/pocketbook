package app_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// A read of the profile writes one journal row in its transaction: whose
// data, who read it, the role, the purpose and the trace. A row that cannot
// be written leaves the read without an answer.
func TestGetProfile_journaled(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	traceID := trace.TraceID{0x0a, 0x0b, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
	ctx := trace.ContextWithSpanContext(f.ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))
	if _, err := f.api.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}
	type journalRow struct {
		player, actor    uuid.UUID
		role, purpose, t string
	}
	read := func() []journalRow {
		rows, err := f.pool.Query(f.ctx, `SELECT player_id, actor_id, actor_role, purpose, trace_id FROM player.access_audit ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		collected, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (journalRow, error) {
			var r journalRow
			return r, row.Scan(&r.player, &r.actor, &r.role, &r.purpose, &r.t)
		})
		if err != nil {
			t.Fatal(err)
		}
		return collected
	}
	want := journalRow{player: id, actor: id, role: "player", purpose: "self_view", t: traceID.String()}
	if got := read(); len(got) != 1 || got[0] != want {
		t.Fatalf("the journal is %+v, want one row %+v", got, want)
	}

	f.players.SetBeforeAccess(func(context.Context) error { return errors.New("the journal is down") })
	got, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if err == nil || got != nil {
		t.Fatalf("GetProfile with a journal that fails = %v, %v, want no profile", got, err)
	}
	if rows := read(); len(rows) != 1 {
		t.Fatalf("the journal has %d rows, want the first one only", len(rows))
	}
	f.players.SetBeforeAccess(nil)
	if _, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: uuid.Must(uuid.NewV7()).String(), PlayerId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetProfile in another brand = %v, want NOT_FOUND", err)
	}
	if rows := read(); len(rows) != 1 {
		t.Fatalf("a read that found nothing left a row of the journal")
	}
}

// The journal row is written in the transaction that read the profile, not
// in one of its own after it. When the row is about to be written, the one
// other session of the database in a transaction is the read's, and the
// last statement it ran is the read of the profile.
func TestGetProfile_journalInReadTx(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	var open []string
	f.players.SetBeforeAccess(func(context.Context) error {
		rows, err := f.pool.Query(f.ctx, `
			SELECT query FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'idle in transaction' AND pid <> pg_backend_pid()`)
		if err != nil {
			return err
		}
		open, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if _, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}
	if len(open) != 1 || !strings.Contains(open[0], "-- name: GetProfile") {
		t.Fatalf("when the row of the journal is written, the transactions open ran last %q; want the one that read the profile", open)
	}
}

// A call that panics inside its transaction gives its turn back. With two
// turns, three panics in a row would otherwise leave the database to
// nobody, and the next read would wait out its deadline. Every call has a
// short deadline, so that a turn kept fails the test in seconds.
func TestGetProfile_panicGivesTurnBack(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	req := &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}
	f.players.SetBeforeAccess(func(context.Context) error { panic("the journal panicked") })
	for range 3 {
		func() {
			ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
			defer cancel()
			defer func() { _ = recover() }()
			_, _ = f.api.GetProfile(ctx, req)
		}()
	}
	f.players.SetBeforeAccess(nil)
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	if _, err := f.api.GetProfile(ctx, req); err != nil {
		t.Fatalf("GetProfile after three panics = %v, want the profile", err)
	}
}

// A limit that is the one in force changes nothing: no version, no event,
// whatever way it is written. Another limit is the next version and its
// event, and the versions grow one by one.
func TestSetLimits_versionOnChange(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	steps := []struct {
		limit       string
		want        string
		newVersion  bool
		wantErrCode codes.Code
	}{
		{limit: "150.00", want: "150", newVersion: true},
		{limit: "150", want: "150", newVersion: false},
		{limit: "150.000", want: "150", newVersion: false},
		{limit: "0", want: "0", newVersion: true},
		{limit: "", want: "", newVersion: true},
		{limit: "", want: "", newVersion: false},
		{limit: "-1", wantErrCode: codes.InvalidArgument},
		{limit: "1e3", wantErrCode: codes.InvalidArgument},
		{limit: "75.5", want: "75.5", newVersion: true},
	}
	version := int64(1)
	for _, step := range steps {
		before := len(f.events(id))
		got, err := f.api.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: id.String(), Limits: &playerv1.Limits{DailyStake: step.limit}})
		if step.wantErrCode != codes.OK {
			if status.Code(err) != step.wantErrCode {
				t.Fatalf("SetLimits(%q) = %v, want %s", step.limit, err, step.wantErrCode)
			}
			continue
		}
		if err != nil || got.GetLimits().GetDailyStake() != step.want {
			t.Fatalf("SetLimits(%q) = %v, %v, want %q", step.limit, got, err, step.want)
		}
		events := f.events(id)
		switch {
		case step.newVersion && len(events) != before+1:
			t.Fatalf("SetLimits(%q) wrote %d events, want 1", step.limit, len(events)-before)
		case !step.newVersion && len(events) != before:
			t.Fatalf("SetLimits(%q) to the limit in force wrote %d events, want none", step.limit, len(events)-before)
		case step.newVersion:
			version++
			last := events[len(events)-1]
			if last.GetEnvelope().GetEntityVersion() != version || last.GetLimits().GetDailyStake() != step.want || last.GetDeleted() {
				t.Fatalf("the event of SetLimits(%q) is %v, want version %d with the limit %q", step.limit, last, version, step.want)
			}
		}
	}
	if _, err := f.api.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), Limits: &playerv1.Limits{DailyStake: "1"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("SetLimits of a player that is not there = %v, want NOT_FOUND", err)
	}
}
