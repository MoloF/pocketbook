package player

import (
	"bytes"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// The reads of the staff (DEC-100169): the players of the brand without
// personal data, and the search of a player by its email, which the journal
// keeps.

// ListPlayers lists the live players of the brand whose registration is
// finished, the newest first, a page at a time, with a masked id, the
// status, the currency, the KYC, the limits and the moment of the
// registration: no name and no email, as it is or in hex, and nothing is
// decrypted. An unfinished registration, an erased player and a player of
// another brand are not listed.
func TestListPlayersHoldsNoPersonalData(t *testing.T) {
	f := newFixture(t)
	var emails []string
	var ids []uuid.UUID
	for range 5 {
		email := marker("email") + "@example.test"
		emails = append(emails, email)
		ids = append(ids, f.register(email))
	}
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: ids[0].String()}); err != nil {
		t.Fatal(err)
	}
	unfinished := uuid.Must(uuid.NewV7())
	if _, err := f.service.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: unfinished.String(),
		FullName: marker("name"), Email: marker("email") + "@example.test", Currency: "EUR",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: ids[4].String(), Limits: &playerv1.Limits{DailyStake: "150"}}); err != nil {
		t.Fatal(err)
	}
	other := &fixture{t: t, ctx: f.ctx, pool: f.pool, keys: f.keys, service: f.service, brand: uuid.Must(uuid.NewV7())}
	other.register(marker("email") + "@example.test")
	opened := f.opened.Load()

	var listed []*playerv1.PlayerSummary
	token := ""
	for page := 0; ; page++ {
		response, err := f.service.ListPlayers(f.ctx, &playerv1.ListPlayersRequest{BrandId: f.brand.String(), PageSize: 3, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		if page > 3 || len(response.GetPlayers()) > 3 {
			t.Fatalf("page %d has %d players, want 3 at most", page, len(response.GetPlayers()))
		}
		answer, err := protojson.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		noForms(t, "the answer of ListPlayers", answer, emails...)
		if bytes.Contains(answer, []byte("marker")) {
			t.Errorf("the answer of ListPlayers holds a marker of a personal value: %s", answer)
		}
		listed = append(listed, response.GetPlayers()...)
		if token = response.GetNextPageToken(); token == "" {
			break
		}
	}
	want := []uuid.UUID{ids[4], ids[3], ids[2], ids[1]}
	if len(listed) != len(want) {
		t.Fatalf("listed %d players, want the %d live ones of the brand: %v", len(listed), len(want), listed)
	}
	for i, summary := range listed {
		id := want[i].String()
		if summary.GetPlayerId() != id || summary.GetMaskedId() != "pl_"+id[len(id)-6:] || summary.GetCurrency() != "USD" ||
			summary.GetStatus() != playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE || summary.GetCreatedAt() == nil {
			t.Errorf("player %d is %v, want %s, masked, active in USD", i, summary, id)
		}
	}
	if listed[0].GetLimits().GetDailyStake() != "150" {
		t.Errorf("the limits of the newest player are %v, want a daily stake of 150", listed[0].GetLimits())
	}
	if f.opened.Load() != opened {
		t.Errorf("ListPlayers decrypted %d fields, want none", f.opened.Load()-opened)
	}
	if _, err := f.service.ListPlayers(f.ctx, &playerv1.ListPlayersRequest{BrandId: f.brand.String(), PageToken: "nonsense"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a token ListPlayers never gave got %v, want INVALID_ARGUMENT", err)
	}
}

// A member of staff finds a player by its email: the search writes a journal
// row with the staff member's subject and role, the purpose staff_search and
// the trace, in the search's transaction; the answer is the player's summary,
// nothing personal in it. An email of nobody is NOT_FOUND and leaves no row;
// an actor that is no member of staff is refused. The sign-in, without an
// actor, writes no row.
func TestTheSearchOfTheStaffIsJournaled(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	traceID := trace.TraceID{0x0c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	ctx := trace.ContextWithSpanContext(f.ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))

	found, err := f.service.FindPlayer(ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: "support-a", ActorRole: "support"})
	if err != nil {
		t.Fatal(err)
	}
	if found.GetPlayerId() != id.String() || found.GetPlayer().GetPlayerId() != id.String() || found.GetPlayer().GetMaskedId() == "" {
		t.Errorf("the search found %v, want %s with its summary", found, id)
	}
	answer, err := protojson.Marshal(found)
	if err != nil {
		t.Fatal(err)
	}
	noForms(t, "the answer of the search", answer, email)

	type row struct{ player, actor, role, purpose, trace string }
	journal := func() []row {
		t.Helper()
		rows, err := f.pool.Query(f.ctx, `SELECT player_id::text, actor_id, actor_role, purpose, trace_id FROM player.access_audit ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var all []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.player, &r.actor, &r.role, &r.purpose, &r.trace); err != nil {
				t.Fatal(err)
			}
			all = append(all, r)
		}
		return all
	}
	want := row{player: id.String(), actor: "support-a", role: "support", purpose: "staff_search", trace: traceID.String()}
	if got := journal(); len(got) != 1 || got[0] != want {
		t.Fatalf("the journal is %+v, want one row %+v", got, want)
	}

	for _, tt := range []struct {
		name string
		req  *playerv1.FindPlayerRequest
		want codes.Code
	}{
		{name: "an email of nobody", req: &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: "nobody@example.test", ActorId: "support-a", ActorRole: "support"}, want: codes.NotFound},
		{name: "a player as the actor", req: &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: "support-a", ActorRole: "player"}, want: codes.InvalidArgument},
		{name: "a role without an actor", req: &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorRole: "admin"}, want: codes.InvalidArgument},
		{name: "the sign-in", req: &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email}, want: codes.OK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			response, err := f.service.FindPlayer(f.ctx, tt.req)
			if status.Code(err) != tt.want {
				t.Fatalf("got %v, want %s", err, tt.want)
			}
			if tt.want == codes.OK && response.GetPlayer() != nil {
				t.Errorf("the sign-in got the summary %v, want the player_id alone", response.GetPlayer())
			}
			if got := journal(); len(got) != 1 {
				t.Errorf("the journal has %d rows, want the one of the search", len(got))
			}
		})
	}
}

// The journal refuses a row whose purpose is not of its role: a player
// reads its own profile, the staff searches (MEC-PII).
func TestTheJournalTiesThePurposeToTheRole(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	for _, tt := range []struct{ name, actor, role, purpose string }{
		{name: "a player that searches", actor: id.String(), role: "player", purpose: "staff_search"},
		{name: "the staff that views a profile", actor: "admin-a", role: "admin", purpose: "self_view"},
		{name: "root that views a profile", actor: "root", role: "root", purpose: "self_view"},
		{name: "an empty actor", actor: "", role: "support", purpose: "staff_search"},
		{name: "a role of nobody", actor: "x", role: "guest", purpose: "staff_search"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.pool.Exec(f.ctx, `INSERT INTO player.access_audit (player_id, actor_id, actor_role, purpose, trace_id) VALUES ($1, $2, $3, $4, '')`,
				id, tt.actor, tt.role, tt.purpose)
			if err == nil {
				t.Error("the journal let the row in")
			}
		})
	}
}

// The journal names the role the search came with, whichever of the staff
// it is, root too, and the staff member's subject: one row a search, each in
// its search's transaction.
func TestTheSearchOfEachRoleOfTheStaffIsJournaledAsIt(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	for i, role := range []string{"support", "finance", "admin", "root"} {
		actor := role + "-b"
		if _, err := f.service.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: actor, ActorRole: role}); err != nil {
			t.Fatalf("the search of %s: %v", role, err)
		}
		var rows int
		var player, gotActor, gotRole, purpose string
		err := f.pool.QueryRow(f.ctx, `
			SELECT count(*) OVER (), player_id::text, actor_id, actor_role, purpose
			FROM player.access_audit ORDER BY id DESC LIMIT 1`).Scan(&rows, &player, &gotActor, &gotRole, &purpose)
		if err != nil {
			t.Fatal(err)
		}
		if rows != i+1 || player != id.String() || gotActor != actor || gotRole != role || purpose != "staff_search" {
			t.Errorf("after the search of %s the journal has %d rows, the last %s by %s as %s for %s; want %d, %s by %s as %s for staff_search",
				role, rows, player, gotActor, gotRole, purpose, i+1, id, actor, role)
		}
	}
}

// A search whose row of the journal is not written answers nothing (MEC-PII,
// «Аудит доступа»): the row and the answer are one transaction. The table
// is made to refuse the row of one actor; the search of that actor fails,
// carries no summary, and leaves no row.
func TestASearchThatIsNotJournaledAnswersNothing(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	f.register(email)
	if _, err := f.pool.Exec(f.ctx, `ALTER TABLE player.access_audit ADD CONSTRAINT test_refuses_one_actor CHECK (actor_id <> 'unjournaled')`); err != nil {
		t.Fatal(err)
	}
	response, err := f.service.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: "unjournaled", ActorRole: "support"})
	if err == nil || response.GetPlayer() != nil || response.GetPlayerId() != "" {
		t.Errorf("a search the journal refused answered %v, %v; want an error and nothing", response, err)
	}
	var rows int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.access_audit`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Errorf("the journal has %d rows, want none", rows)
	}
}
