package app_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// A player is found by its email without a decryption: the address written
// another way finds it, and no field is opened to find it. The same address
// in the brand is refused EMAIL_TAKEN by the unique index; in another brand
// it registers.
func TestFindByEmail_blindIndex(t *testing.T) {
	f := newFixture(t)
	id := f.register("Player.One@Example.TEST")
	f.opened.Store(0)

	found, err := f.players.FindByEmail(f.ctx, ids.BrandID{UUID: f.brand}, pii.String("  player.one@example.test\t"))
	if err != nil || found.UUID != id {
		t.Fatalf("FindByEmail = %s, %v, want %s", found, err, id)
	}
	if opened := f.opened.Load(); opened != 0 {
		t.Fatalf("the search decrypted %d fields, want none", opened)
	}
	if _, err := f.players.FindByEmail(f.ctx, ids.BrandID{UUID: uuid.Must(uuid.NewV7())}, pii.String("player.one@example.test")); !errors.Is(err, profile.ErrNotFound) {
		t.Fatalf("FindByEmail in another brand = %v, want nothing", err)
	}

	_, err = f.api.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "Another", Email: "PLAYER.ONE@example.test ", Currency: "USD",
	})
	if code, reason := codeAndReason(err); code != codes.AlreadyExists || reason != grpcapi.ReasonEmailTaken {
		t.Fatalf("Register with the email of the brand = %v, want ALREADY_EXISTS %s", err, grpcapi.ReasonEmailTaken)
	}
	elsewhere := uuid.Must(uuid.NewV7())
	if _, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        uuid.Must(uuid.NewV7()).String(), PlayerId: elsewhere.String(), FullName: "Another", Email: "player.one@example.test", Currency: "USD",
	}); err != nil {
		t.Fatalf("Register with the email in another brand: %v", err)
	}
	// The brand is in the index itself, not only beside it: the same email
	// in two brands has two indexes, and one of them confirms nothing of the
	// other.
	var sameIndex bool
	if err := f.pool.QueryRow(f.ctx, `SELECT a.email_hmac = b.email_hmac FROM player.player_index a, player.player_index b WHERE a.player_id = $1 AND b.player_id = $2`, id, elsewhere).Scan(&sameIndex); err != nil {
		t.Fatal(err)
	}
	if sameIndex {
		t.Fatal("the same email has the same index in two brands")
	}
	_, err = f.api.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: id.String(), FullName: "Again", Email: "again@example.test", Currency: "USD",
	})
	if code, reason := codeAndReason(err); code != codes.AlreadyExists || reason != grpcapi.ReasonPlayerExists {
		t.Fatalf("Register again = %v, want ALREADY_EXISTS %s", err, grpcapi.ReasonPlayerExists)
	}
}

// BFF's sign-in finds a player by its email through the API, by the blind
// index alone. An email of nobody, an erased player, a brand that is no
// UUID and an email that is no address all get the same NOT_FOUND.
func TestFindByEmail_indexOnly(t *testing.T) {
	f := newFixture(t)
	id := f.register("Sign.In@Example.TEST")
	f.erase(f.register("gone@example.test"))
	f.opened.Store(0)
	got, err := f.api.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: " sign.in@example.test "})
	if err != nil || got.GetPlayerId() != id.String() {
		t.Fatalf("FindPlayer = %v, %v, want %s", got, err, id)
	}
	if opened := f.opened.Load(); opened != 0 {
		t.Fatalf("FindPlayer decrypted %d fields, want none", opened)
	}
	for _, req := range []*playerv1.FindPlayerRequest{
		{BrandId: f.brand.String(), Email: "nobody@example.test"},
		{BrandId: f.brand.String(), Email: "gone@example.test"},
		{BrandId: uuid.Must(uuid.NewV7()).String(), Email: "sign.in@example.test"},
		{BrandId: "brand", Email: "sign.in@example.test"},
		{BrandId: f.brand.String(), Email: "no address"},
	} {
		if _, err := f.api.FindPlayer(f.ctx, req); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "no such player" {
			t.Errorf("FindPlayer(%q in %q) = %v, want the one NOT_FOUND", req.GetEmail(), req.GetBrandId(), err)
		}
	}
}

// FindPlayer finds a player by the blind index alone, so it needs no key
// that opens the data. Scenarios with the same index key and another master
// key cannot open the profile, and still find the player. A search that
// unwraps a data key or opens a field, through the counted opener or by
// pii.Open directly, fails here; the counter of TestFindByEmail_indexOnly
// sees the opener only.
func TestFindByEmail_noDataKey(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	read, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	email := read.GetProfile().GetEmail()

	_, blind := f.serve(testConfig(), testKeys(t, "n"))
	_, err = blind.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "player-service: "+pii.ErrOpen.Error() {
		t.Fatalf("GetProfile with another master key = %v, want INTERNAL: the test needs scenarios that cannot open the data", err)
	}
	got, err := blind.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: strings.ToUpper(email)})
	if err != nil || got.GetPlayerId() != id.String() {
		t.Fatalf("FindPlayer with another master key = %v, %v, want %s by the index alone", got, err, id)
	}
}

// ListPlayers lists the brand's live players whose registration is
// finished, the newest first, a page at a time, with a masked id, the
// status, the currency, the KYC, the limits and the moment of the
// registration: no name and no email, as it is or in hex, and nothing is
// decrypted. An unfinished registration, an erased player and a player of
// another brand are not listed.
func TestListPlayers(t *testing.T) {
	f := newFixture(t)
	var emails []string
	var ids []uuid.UUID
	for range 5 {
		email := marker("email") + "@example.test"
		emails = append(emails, email)
		ids = append(ids, f.register(email))
	}
	f.erase(ids[0])
	if _, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(),
		FullName: marker("name"), Email: marker("email") + "@example.test", Currency: "EUR",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.api.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: ids[4].String(), Limits: &playerv1.Limits{DailyStake: "150"}}); err != nil {
		t.Fatal(err)
	}
	f.inBrand(uuid.Must(uuid.NewV7())).register(marker("email") + "@example.test")
	opened := f.opened.Load()

	listed := f.listAll(emails)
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
	if _, err := f.api.ListPlayers(f.ctx, &playerv1.ListPlayersRequest{BrandId: f.brand.String(), PageToken: "nonsense"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a token ListPlayers never gave got %v, want INVALID_ARGUMENT", err)
	}
}

// listAll lists the brand's players in pages of three, checking that no
// answer holds one of the emails or a marker of a personal value.
func (f *fixture) listAll(emails []string) []*playerv1.PlayerSummary {
	t := f.t
	t.Helper()
	var listed []*playerv1.PlayerSummary
	token := ""
	for page := 0; ; page++ {
		response, err := f.api.ListPlayers(f.ctx, &playerv1.ListPlayersRequest{BrandId: f.brand.String(), PageSize: 3, PageToken: token})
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
			return listed
		}
	}
}

// journalRow is a row of the journal, every column as text.
type journalRow struct{ player, actor, role, purpose, trace string }

// journal reads the whole journal, oldest first.
func (f *fixture) journal() []journalRow {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT player_id::text, actor_id, actor_role, purpose, trace_id FROM player.access_audit ORDER BY id`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var all []journalRow
	for rows.Next() {
		var r journalRow
		if err := rows.Scan(&r.player, &r.actor, &r.role, &r.purpose, &r.trace); err != nil {
			f.t.Fatal(err)
		}
		all = append(all, r)
	}
	return all
}

// A member of staff finds a player by its email: the search writes a
// journal row with the staff member's subject and role, the purpose
// staff_search and the trace, in the search's transaction; the answer is
// the player's summary, nothing personal in it. An email of nobody is
// NOT_FOUND and leaves no row; an actor that is no member of staff is
// refused. The sign-in, without an actor, writes no row.
func TestSearch_journaled(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	traceID := trace.TraceID{0x0c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	ctx := trace.ContextWithSpanContext(f.ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))

	found, err := f.api.FindPlayer(ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: "support-a", ActorRole: "support"})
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

	want := journalRow{player: id.String(), actor: "support-a", role: "support", purpose: "staff_search", trace: traceID.String()}
	if got := f.journal(); len(got) != 1 || got[0] != want {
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
			response, err := f.api.FindPlayer(f.ctx, tt.req)
			if status.Code(err) != tt.want {
				t.Fatalf("got %v, want %s", err, tt.want)
			}
			if tt.want == codes.OK && response.GetPlayer() != nil {
				t.Errorf("the sign-in got the summary %v, want the player_id alone", response.GetPlayer())
			}
			if got := f.journal(); len(got) != 1 {
				t.Errorf("the journal has %d rows, want the one of the search", len(got))
			}
		})
	}
}

// The journal refuses a row whose purpose is not its role's: a player reads
// its own profile, the staff searches.
func TestSearch_purposeTiedToRole(t *testing.T) {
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
// it is, root too, and the staff member's subject: one row a search, each
// in its search's transaction.
func TestSearch_eachStaffRole(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	for i, role := range []string{"support", "finance", "admin", "root"} {
		actor := role + "-b"
		if _, err := f.api.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: actor, ActorRole: role}); err != nil {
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

// A search whose journal row is not written answers nothing: the row and
// the answer are one transaction. The table is made to refuse one actor's
// row; that actor's search fails, carries no summary, and leaves no row.
func TestSearch_unjournaledAnswersNothing(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	f.register(email)
	if _, err := f.pool.Exec(f.ctx, `ALTER TABLE player.access_audit ADD CONSTRAINT test_refuses_one_actor CHECK (actor_id <> 'unjournaled')`); err != nil {
		t.Fatal(err)
	}
	response, err := f.api.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email, ActorId: "unjournaled", ActorRole: "support"})
	if err == nil || response.GetPlayer() != nil || response.GetPlayerId() != "" {
		t.Errorf("a search the journal refused answered %v, %v; want an error and nothing", response, err)
	}
	if rows := f.count(`SELECT count(*) FROM player.access_audit`); rows != 0 {
		t.Errorf("the journal has %d rows, want none", rows)
	}
}
