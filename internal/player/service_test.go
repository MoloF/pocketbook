package player

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// codeAndReason are the code of a status and the reason of its ErrorInfo.
func codeAndReason(err error) (codes.Code, string) {
	s := status.Convert(err)
	return s.Code(), reasonOfStatus(s)
}

func reasonOfStatus(s *status.Status) string {
	for _, detail := range s.Details() {
		if info, ok := detail.(interface{ GetReason() string }); ok {
			return info.GetReason()
		}
	}
	return ""
}

// noForms fails the test when data holds the value as it is or in hex.
func noForms(t *testing.T, where string, data []byte, values ...string) {
	t.Helper()
	for _, value := range values {
		for _, form := range []string{value, hex.EncodeToString([]byte(value)), strings.ToUpper(hex.EncodeToString([]byte(value)))} {
			if bytes.Contains(data, []byte(form)) {
				t.Errorf("%s holds a personal value (%d bytes) in the clear or in hex", where, len(value))
			}
		}
	}
}

// T-0015 AC-01: the personal fields lie encrypted. After a registration and
// the KYC with marked values, neither the rows of the player nor a dump of
// the whole schema hold a marker as it is or in hex; the event carries none
// either. The service opens its own fields, and a ciphertext moved into the
// row of another player or into another column opens nowhere.
func TestPersonalFieldsAreEncryptedInTheDatabase(t *testing.T) {
	f := newFixture(t)
	name, email, document := marker("name"), marker("email")+"@example.test", marker("doc")
	id, other := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	for _, player := range []struct {
		id    uuid.UUID
		name  string
		email string
	}{{id, name, email}, {other, marker("other"), marker("other") + "@example.test"}} {
		if _, err := f.service.Register(f.ctx, &playerv1.RegisterRequest{
			IdempotencyKey: newKey(),
			BrandId:        f.brand.String(), PlayerId: player.id.String(), FullName: player.name, Email: player.email, Currency: "EUR",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.service.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: id.String(), DocumentNumber: document}); err != nil {
		t.Fatal(err)
	}

	noForms(t, "the schema player", f.dump(), name, email, document)
	for _, event := range f.events(id) {
		payload, err := proto.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		noForms(t, "PlayerUpdated", payload, name, email, document)
	}

	got, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if p := got.GetProfile(); p.GetFullName() != name || p.GetEmail() != email || p.GetCurrency() != "EUR" || p.GetKycStatus() != playerv1.KycStatus_KYC_STATUS_SUBMITTED {
		t.Fatalf("GetProfile = %v, want the values registered", p)
	}

	// The ciphertexts and the keys as the table has them.
	sealed := map[uuid.UUID]map[string][]byte{}
	for _, player := range []uuid.UUID{id, other} {
		var fullName, mail, wrapped []byte
		err := f.pool.QueryRow(f.ctx, `SELECT p.full_name, p.email, k.wrapped FROM player.players p JOIN player.player_keys k USING (player_id) WHERE p.player_id = $1`, player).
			Scan(&fullName, &mail, &wrapped)
		if err != nil {
			t.Fatal(err)
		}
		sealed[player] = map[string][]byte{"full_name": fullName, "email": mail, "wrapped": wrapped}
	}
	keyOf := func(player uuid.UUID) []byte {
		key, err := f.keys.Unwrap(player.String(), sealed[player]["wrapped"])
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	if opened, err := pii.Open(keyOf(id), id.String(), fieldEmail, sealed[id]["email"]); err != nil || string(opened) != email {
		t.Fatalf("the email opens as %q, %v", opened, err)
	}
	moved := []struct {
		name          string
		key           []byte
		player, field string
		value         []byte
	}{
		{"the email in the column of the name", keyOf(id), id.String(), fieldFullName, sealed[id]["email"]},
		{"the name in the row of another player, with its key", keyOf(other), other.String(), fieldFullName, sealed[id]["full_name"]},
		{"the name of another player under its id with this key", keyOf(id), id.String(), fieldFullName, sealed[other]["full_name"]},
	}
	for _, tt := range moved {
		if _, err := pii.Open(tt.key, tt.player, tt.field, tt.value); !errors.Is(err, pii.ErrOpen) {
			t.Errorf("%s: Open = %v, want ErrOpen", tt.name, err)
		}
	}
	if _, err := f.keys.Unwrap(other.String(), sealed[id]["wrapped"]); !errors.Is(err, pii.ErrOpen) {
		t.Errorf("the key of one player unwraps for another: %v", err)
	}
}

// T-0015 AC-02: a player is found by its email without a decryption: the
// address written another way finds it, and the service opens no field to
// find it. The same address in the brand is refused EMAIL_TAKEN by the
// unique index; in another brand it registers.
func TestEmailIsFoundByTheBlindIndex(t *testing.T) {
	f := newFixture(t)
	id := f.register("Player.One@Example.TEST")
	f.opened.Store(0)

	found, ok, err := f.service.FindByEmail(f.ctx, f.brand, "  player.one@example.test\t")
	if err != nil || !ok || found != id {
		t.Fatalf("FindByEmail = %s, %v, %v, want %s", found, ok, err, id)
	}
	if opened := f.opened.Load(); opened != 0 {
		t.Fatalf("the search decrypted %d fields, want none", opened)
	}
	if _, ok, err := f.service.FindByEmail(f.ctx, uuid.Must(uuid.NewV7()), "player.one@example.test"); err != nil || ok {
		t.Fatalf("FindByEmail in another brand = %v, %v, want nothing", ok, err)
	}

	_, err = f.service.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "Another", Email: "PLAYER.ONE@example.test ", Currency: "USD",
	})
	if code, reason := codeAndReason(err); code != codes.AlreadyExists || reason != ReasonEmailTaken {
		t.Fatalf("Register with the email of the brand = %v, want ALREADY_EXISTS %s", err, ReasonEmailTaken)
	}
	elsewhere := uuid.Must(uuid.NewV7())
	if _, err := f.service.Register(f.ctx, &playerv1.RegisterRequest{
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
	_, err = f.service.Register(f.ctx, &playerv1.RegisterRequest{
		IdempotencyKey: newKey(),
		BrandId:        f.brand.String(), PlayerId: id.String(), FullName: "Again", Email: "again@example.test", Currency: "USD",
	})
	if code, reason := codeAndReason(err); code != codes.AlreadyExists || reason != ReasonPlayerExists {
		t.Fatalf("Register again = %v, want ALREADY_EXISTS %s", err, ReasonPlayerExists)
	}
}

// T-0015 AC-03: after Erase nothing the service has opens the data of the
// player. A ciphertext copied before the erasure opens with no data key the
// service still holds; the profile is NOT_FOUND, the email is found no more,
// the key and the index are gone and the row keeps no ciphertext. A second
// Erase writes no event, a Register of the erased player is refused, and a
// player that never registered is erased into a tombstone that refuses a
// later Register too.
func TestAfterEraseTheDataCannotBeRead(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	id := f.register(email)
	if _, err := f.service.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: id.String(), DocumentNumber: marker("doc")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: id.String(), Limits: &playerv1.Limits{DailyStake: "50"}}); err != nil {
		t.Fatal(err)
	}
	survivor := f.register(marker("survivor") + "@example.test")
	var copied [][]byte
	var fullName, mail, document []byte
	if err := f.pool.QueryRow(f.ctx, `SELECT full_name, email, document_number FROM player.players WHERE player_id = $1`, id).Scan(&fullName, &mail, &document); err != nil {
		t.Fatal(err)
	}
	copied = append(copied, fullName, mail, document)

	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}

	// Every data key the service can still unwrap, and the master key
	// itself, tried on every ciphertext copied before.
	type keyRow struct {
		owner   uuid.UUID
		wrapped []byte
	}
	rows, err := f.pool.Query(f.ctx, `SELECT player_id, wrapped FROM player.player_keys`)
	if err != nil {
		t.Fatal(err)
	}
	held, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (keyRow, error) {
		var k keyRow
		return k, row.Scan(&k.owner, &k.wrapped)
	})
	if err != nil {
		t.Fatal(err)
	}
	var keys [][]byte
	for _, k := range held {
		if k.owner == id {
			t.Fatal("the key of the erased player is still in player_keys")
		}
		key, err := f.keys.Unwrap(k.owner.String(), k.wrapped)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if len(keys) != 1 {
		t.Fatalf("player_keys has %d keys, want the one of the survivor %s", len(keys), survivor)
	}
	for _, key := range keys {
		for _, value := range copied {
			for _, field := range []string{fieldFullName, fieldEmail, fieldDocument} {
				if _, err := pii.Open(key, id.String(), field, value); err == nil {
					t.Fatalf("a ciphertext of the erased player opens with a key the service holds")
				}
			}
		}
	}

	if _, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetProfile of the erased player = %v, want NOT_FOUND", err)
	}
	if _, ok, err := f.service.FindByEmail(f.ctx, f.brand, email); err != nil || ok {
		t.Fatalf("FindByEmail of the erased player = %v, %v, want nothing", ok, err)
	}
	var indexed, ciphertexts int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.player_index WHERE player_id = $1`, id).Scan(&indexed); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT num_nonnulls(full_name, email, document_number) FROM player.players WHERE player_id = $1 AND erased_at IS NOT NULL`, id).Scan(&ciphertexts); err != nil {
		t.Fatal(err)
	}
	if indexed != 0 || ciphertexts != 0 {
		t.Fatalf("after Erase the index has %d rows of the player and its row %d ciphertexts, want none", indexed, ciphertexts)
	}

	events := f.events(id)
	last := events[len(events)-1]
	if !last.GetDeleted() || last.GetEnvelope().GetEntityVersion() != 3 || last.GetLimits().GetDailyStake() != "50" || last.GetCurrency() != "USD" {
		t.Fatalf("the last event is %v, want deleted at version 3 with the state of the player", last)
	}
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatalf("Erase again: %v", err)
	}
	if again := f.events(id); len(again) != len(events) {
		t.Fatalf("Erase again wrote %d events, want none", len(again)-len(events))
	}
	_, err = f.service.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: id.String(), FullName: "Back", Email: email, Currency: "USD"})
	if code, reason := codeAndReason(err); code != codes.FailedPrecondition || reason != ReasonPlayerErased {
		t.Fatalf("Register of the erased player = %v, want FAILED_PRECONDITION %s", err, ReasonPlayerErased)
	}
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: uuid.Must(uuid.NewV7()).String(), PlayerId: survivor.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("Erase of a player of another brand = %v, want NOT_FOUND", err)
	}

	stranger := uuid.Must(uuid.NewV7())
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: stranger.String()}); err != nil {
		t.Fatalf("Erase of a player that never registered: %v", err)
	}
	tombstone := f.events(stranger)
	if len(tombstone) != 1 || !tombstone[0].GetDeleted() || tombstone[0].GetEnvelope().GetEntityVersion() != 1 {
		t.Fatalf("the events of the tombstone are %v, want one deleted at version 1", tombstone)
	}
	_, err = f.service.Register(f.ctx, &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: stranger.String(), FullName: "Late", Email: "late@example.test", Currency: "USD"})
	if code, reason := codeAndReason(err); code != codes.FailedPrecondition || reason != ReasonPlayerErased {
		t.Fatalf("Register over the tombstone = %v, want FAILED_PRECONDITION %s", err, ReasonPlayerErased)
	}
}

// T-0015 AC-06: a read of the profile writes one row of the journal in its
// transaction: whose data, who read it, the role, the purpose and the trace.
// A row that cannot be written leaves the read without an answer.
func TestEveryReadIsJournaled(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	traceID := trace.TraceID{0x0a, 0x0b, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
	ctx := trace.ContextWithSpanContext(f.ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))
	if _, err := f.service.GetProfile(ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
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

	f.service.beforeAudit = func(context.Context) error { return errors.New("the journal is down") }
	got, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if err == nil || got != nil {
		t.Fatalf("GetProfile with a journal that fails = %v, %v, want no profile", got, err)
	}
	if rows := read(); len(rows) != 1 {
		t.Fatalf("the journal has %d rows, want the first one only", len(rows))
	}
	f.service.beforeAudit = nil
	if _, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: uuid.Must(uuid.NewV7()).String(), PlayerId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetProfile in another brand = %v, want NOT_FOUND", err)
	}
	if rows := read(); len(rows) != 1 {
		t.Fatalf("a read that found nothing left a row of the journal")
	}
}

// A limit that is the one in force changes nothing: no version, no event,
// whatever way it is written. Another limit is the next version and its
// event, and the versions grow one by one.
func TestSetLimitsWritesAVersionOnlyForAChange(t *testing.T) {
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
		got, err := f.service.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: id.String(), Limits: &playerv1.Limits{DailyStake: step.limit}})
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
	if _, err := f.service.SetLimits(f.ctx, &playerv1.SetLimitsRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), Limits: &playerv1.Limits{DailyStake: "1"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("SetLimits of a player that is not there = %v, want NOT_FOUND", err)
	}
}

// A request is checked before anything is sealed or written, and the text
// of a refusal never quotes what the request carried.
func TestRequestsAreCheckedWithoutQuotingThem(t *testing.T) {
	f := newFixture(t)
	tooLong := strings.Repeat("x", 255)
	tests := []struct {
		name string
		req  *playerv1.RegisterRequest
	}{
		{"a brand that is no UUID", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: "brand", PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "A", Email: "a@b.test", Currency: "USD"}},
		{"an empty name", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "  ", Email: "a@b.test", Currency: "USD"}},
		{"a name of 201 bytes", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: tooLong[:201], Email: "a@b.test", Currency: "USD"}},
		{"an email without @", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "A", Email: "secret-address", Currency: "USD"}},
		{"an email of 255 bytes", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "A", Email: tooLong[:250] + "@b.te", Currency: "USD"}},
		{"a currency the service does not take", &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: "A", Email: "a@b.test", Currency: "XYZ"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.service.Register(f.ctx, tt.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Register = %v, want INVALID_ARGUMENT", err)
			}
			for _, value := range []string{tt.req.GetFullName(), tt.req.GetEmail()} {
				if strings.TrimSpace(value) != "" && len(value) > 2 && strings.Contains(status.Convert(err).Message(), value) {
					t.Fatalf("the refusal quotes the request: %v", err)
				}
			}
		})
	}
	var players int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.players`).Scan(&players); err != nil || players != 0 {
		t.Fatalf("the refused requests left %d players, %v", players, err)
	}
	_, err := f.service.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), DocumentNumber: strings.Repeat("9", 65)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SubmitKyc of a document of 65 bytes = %v, want INVALID_ARGUMENT", err)
	}
	_, err = f.service.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(), DocumentNumber: "A1"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("SubmitKyc of a player that is not there = %v, want NOT_FOUND", err)
	}
}

// T-0015, round 2: a call that panics inside its transaction gives its turn
// back. With two turns, three panics in a row would otherwise leave the
// database to nobody, and the next read would wait out its deadline. Every
// call has a short deadline, so that a turn kept fails the test in seconds.
func TestAPanicGivesItsTurnBack(t *testing.T) {
	f := newFixture(t)
	id := f.register(marker("email") + "@example.test")
	req := &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()}
	f.service.beforeAudit = func(context.Context) error { panic("the journal panicked") }
	for range 3 {
		func() {
			ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
			defer cancel()
			defer func() { _ = recover() }()
			_, _ = f.service.GetProfile(ctx, req)
		}()
	}
	f.service.beforeAudit = nil
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	if _, err := f.service.GetProfile(ctx, req); err != nil {
		t.Fatalf("GetProfile after three panics = %v, want the profile", err)
	}
}

// PR-100303: the sign-in of BFF finds a player by its email through the
// API, by the blind index alone. An email of nobody, an erased player, a
// brand that is no UUID and an email that is no address all get the same
// NOT_FOUND.
func TestFindPlayerAnswersByTheIndexOnly(t *testing.T) {
	f := newFixture(t)
	id := f.register("Sign.In@Example.TEST")
	erased := f.register("gone@example.test")
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: erased.String()}); err != nil {
		t.Fatal(err)
	}
	f.opened.Store(0)
	got, err := f.service.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: " sign.in@example.test "})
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
		if _, err := f.service.FindPlayer(f.ctx, req); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "no such player" {
			t.Errorf("FindPlayer(%q in %q) = %v, want the one NOT_FOUND", req.GetEmail(), req.GetBrandId(), err)
		}
	}
}
