package app_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The personal fields lie sealed. After a registration and the KYC with
// marked values, neither the player's rows nor a dump of the whole schema
// hold a marker as it is or in hex, and neither do the events. The service
// opens its own fields, and a ciphertext moved into another player's row or
// into another column opens nowhere.
func TestRegister_sealed(t *testing.T) {
	f := newFixture(t)
	name, email, document := marker("name"), marker("email")+"@example.test", marker("doc")
	id, other := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	for _, player := range []struct {
		id    uuid.UUID
		name  string
		email string
	}{{id, name, email}, {other, marker("other"), marker("other") + "@example.test"}} {
		if _, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{
			IdempotencyKey: newKey(),
			BrandId:        f.brand.String(), PlayerId: player.id.String(), FullName: player.name, Email: player.email, Currency: "EUR",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.api.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: f.brand.String(), PlayerId: id.String(), DocumentNumber: document}); err != nil {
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

	got, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if p := got.GetProfile(); p.GetFullName() != name || p.GetEmail() != email || p.GetCurrency() != "EUR" || p.GetKycStatus() != playerv1.KycStatus_KYC_STATUS_SUBMITTED {
		t.Fatalf("GetProfile = %v, want the values registered", p)
	}
	checkSealedInPlace(f, id, other, email)
}

// sealedRow is a player's ciphertexts and wrapped key as the tables keep
// them.
type sealedRow struct {
	fullName, email, wrapped []byte
}

// checkSealedInPlace checks that the email of id opens with its key and
// field, and that no ciphertext opens moved to another column or to the
// row of other.
func checkSealedInPlace(f *fixture, id, other uuid.UUID, email string) {
	t := f.t
	t.Helper()
	sealed := map[uuid.UUID]sealedRow{}
	for _, player := range []uuid.UUID{id, other} {
		var row sealedRow
		err := f.pool.QueryRow(f.ctx, `SELECT p.full_name, p.email, k.wrapped FROM player.players p JOIN player.player_keys k USING (player_id) WHERE p.player_id = $1`, player).
			Scan(&row.fullName, &row.email, &row.wrapped)
		if err != nil {
			t.Fatal(err)
		}
		sealed[player] = row
	}
	keyOf := func(player uuid.UUID) []byte {
		key, err := f.keys.Unwrap(player.String(), sealed[player].wrapped)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	if opened, err := pii.Open(keyOf(id), id.String(), "email", sealed[id].email); err != nil || string(opened) != email {
		t.Fatalf("the email opens as %q, %v", opened, err)
	}
	moved := []struct {
		name          string
		key           []byte
		player, field string
		value         []byte
	}{
		{"the email in the column of the name", keyOf(id), id.String(), "full_name", sealed[id].email},
		{"the name in the row of another player, with its key", keyOf(other), other.String(), "full_name", sealed[id].fullName},
		{"the name of another player under its id with this key", keyOf(id), id.String(), "full_name", sealed[other].fullName},
	}
	for _, tt := range moved {
		if _, err := pii.Open(tt.key, tt.player, tt.field, tt.value); !errors.Is(err, pii.ErrOpen) {
			t.Errorf("%s: Open = %v, want ErrOpen", tt.name, err)
		}
	}
	if _, err := f.keys.Unwrap(other.String(), sealed[id].wrapped); !errors.Is(err, pii.ErrOpen) {
		t.Errorf("the key of one player unwraps for another: %v", err)
	}
}

// A request is checked before anything is sealed or written, and a
// refusal's text never quotes what the request carried.
func TestRegister_refusalsQuoteNothing(t *testing.T) {
	f := newFixture(t)
	tooLong := strings.Repeat("x", 255)
	request := func(brand, name, email, currency string) *playerv1.RegisterRequest {
		return &playerv1.RegisterRequest{IdempotencyKey: newKey(), BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), FullName: name, Email: email, Currency: currency}
	}
	brand := f.brand.String()
	tests := []struct {
		name string
		req  *playerv1.RegisterRequest
	}{
		{"a brand that is no UUID", request("brand", "A", "a@b.test", "USD")},
		{"an empty name", request(brand, "  ", "a@b.test", "USD")},
		{"a name of 201 bytes", request(brand, tooLong[:201], "a@b.test", "USD")},
		{"an email without @", request(brand, "A", "secret-address", "USD")},
		{"an email of 255 bytes", request(brand, "A", tooLong[:250]+"@b.te", "USD")},
		{"a currency the service does not take", request(brand, "A", "a@b.test", "XYZ")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.api.Register(f.ctx, tt.req)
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
	if players := f.count(`SELECT count(*) FROM player.players`); players != 0 {
		t.Fatalf("the refused requests left %d players", players)
	}
	_, err := f.api.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), DocumentNumber: strings.Repeat("9", 65)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SubmitKyc of a document of 65 bytes = %v, want INVALID_ARGUMENT", err)
	}
	_, err = f.api.SubmitKyc(f.ctx, &playerv1.SubmitKycRequest{BrandId: brand, PlayerId: uuid.Must(uuid.NewV7()).String(), DocumentNumber: "A1"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("SubmitKyc of a player that is not there = %v, want NOT_FOUND", err)
	}
}

// A sign-up without a key, or with one longer than the limit, is refused
// before anything is written.
func TestRegister_keyChecked(t *testing.T) {
	f := newFixture(t)
	for _, key := range []string{"", string(bytes.Repeat([]byte("k"), profile.MaxKeyBytes+1))} {
		if _, err := f.signUp(key, "No Key", marker("email")+"@example.test"); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("a sign-up with a key of %d bytes: %v, want INVALID_ARGUMENT", len(key), err)
		}
	}
}

// A registration is written first and finished once BFF has made the login.
// Until then the email finds nobody; a repeat of the sign-up with the same
// key answers the registration it started, with its own profile, whatever
// player_id and name the repeat brings, and leaves no second player; once
// finished, the email is taken for every key.
func TestRegister_repeat(t *testing.T) {
	f := newFixture(t)
	key, email := newKey(), marker("email")+"@example.test"
	first, err := f.signUp(key, "First Name", email)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.MustParse(first.GetProfile().GetPlayerId())
	if got := f.found(email); got != uuid.Nil {
		t.Fatalf("an unfinished registration is found by its email: %s", got)
	}

	again, err := f.signUp(key, "Another Name", email)
	if err != nil {
		t.Fatalf("a repeat with the same key: %v", err)
	}
	if got := again.GetProfile(); got.GetPlayerId() != id.String() || got.GetFullName() != "First Name" || got.GetEmail() != email {
		t.Fatalf("a repeat answered %s %q %q, want the registration it started: %s %q %q",
			got.GetPlayerId(), got.GetFullName(), got.GetEmail(), id, "First Name", email)
	}
	players := f.count(`SELECT count(*) FROM player.players WHERE brand_id = $1`, f.brand)
	reads := f.count(`SELECT count(*) FROM player.access_audit WHERE player_id = $1`, id)
	if players != 1 || reads != 1 {
		t.Fatalf("after a repeat the brand has %d players and the journal %d reads, want 1 and 1", players, reads)
	}

	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatalf("FinishRegistration of a finished registration: %v, want the same empty answer", err)
	}
	if got := f.found(email); got != id {
		t.Fatalf("a finished registration: FindPlayer found %s, want %s", got, id)
	}
	if _, err := f.signUp(key, "First Name", email); reasonOf(err) != grpcapi.ReasonEmailTaken {
		t.Fatalf("a sign-up with the key of a finished registration: %v, want EMAIL_TAKEN", err)
	}
}

// Only the key that started a registration finishes it. Another key gets
// EMAIL_TAKEN while the registration is young, and the registration stays
// as it was.
func TestRegister_anotherKey(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	first, err := f.signUp(newKey(), "Owner", email)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.signUp(newKey(), "Somebody Else", email); reasonOf(err) != grpcapi.ReasonEmailTaken {
		t.Fatalf("another key while the registration is young: %v, want EMAIL_TAKEN", err)
	}
	got, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: first.GetProfile().GetPlayerId()})
	if err != nil || got.GetProfile().GetFullName() != "Owner" {
		t.Fatalf("the registration after another key: %v, %v; want it as it was", got, err)
	}
}

// An unfinished registration older than its time to live gives its email
// up. The next sign-up erases it as DELETE /me erases a player, with its
// tombstone and its event, and takes the email. A finished registration
// never expires.
func TestRegister_expired(t *testing.T) {
	f := newFixture(t)
	cfg := testConfig()
	cfg.SignupTTL = 50 * time.Millisecond
	f.players, f.api = f.serve(cfg, f.keys)
	email, kept := marker("email")+"@example.test", marker("kept")+"@example.test"
	stale, err := f.signUp(newKey(), "Stale", email)
	if err != nil {
		t.Fatal(err)
	}
	keptID := f.register(kept)
	time.Sleep(200 * time.Millisecond)

	fresh, err := f.signUp(newKey(), "Fresh", email)
	if err != nil {
		t.Fatalf("a sign-up after the registration expired: %v, want the email", err)
	}
	staleID := uuid.MustParse(stale.GetProfile().GetPlayerId())
	if _, err := f.api.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: staleID.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("the expired registration after another sign-up: %v, want it erased", err)
	}
	keys := f.count(`SELECT count(*) FROM player.player_keys WHERE player_id = $1`, staleID)
	events := f.events(staleID)
	if keys != 0 || len(events) != 2 || !events[1].GetDeleted() || events[1].GetEnvelope().GetEntityVersion() != 2 {
		t.Fatalf("the expired registration keeps %d keys and has %d events, want its key gone and its tombstone at version 2", keys, len(events))
	}
	if fresh.GetProfile().GetPlayerId() == staleID.String() || fresh.GetProfile().GetFullName() != "Fresh" {
		t.Fatalf("the new sign-up answered %v, want a new player", fresh.GetProfile())
	}
	if _, err := f.signUp(newKey(), "Other", kept); reasonOf(err) != grpcapi.ReasonEmailTaken {
		t.Fatalf("a sign-up with the email of a finished registration past the time to live: %v, want EMAIL_TAKEN", err)
	}
	if got := f.found(kept); got != keptID {
		t.Fatalf("the finished registration: FindPlayer found %s, want %s", got, keptID)
	}
}

// The service keeps only the SHA-256 of a sign-up's key, and drops it once
// the registration is finished.
func TestRegister_keyHashOnly(t *testing.T) {
	f := newFixture(t)
	key := "the key " + newKey()
	answer, err := f.signUp(key, "Hashed", marker("email")+"@example.test")
	if err != nil {
		t.Fatal(err)
	}
	id := answer.GetProfile().GetPlayerId()
	var stored []byte
	if err := f.pool.QueryRow(f.ctx, `SELECT signup_key_hash FROM player.players WHERE player_id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte(key))
	if !bytes.Equal(stored, want[:]) {
		t.Fatalf("the stored key is %x, want its SHA-256 %x", stored, want)
	}
	var holds bool
	if err := f.pool.QueryRow(f.ctx, `SELECT position(convert_to($2, 'UTF8') in t::text::bytea) > 0 FROM player.players AS t WHERE player_id = $1`, id, key).Scan(&holds); err != nil {
		t.Fatal(err)
	}
	if holds {
		t.Fatal("the row of the player holds the key itself")
	}
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id}); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT signup_key_hash FROM player.players WHERE player_id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != nil {
		t.Fatalf("a finished registration keeps the hash of its key: %x", stored)
	}
}

// Two registrations of one email in one brand that run at the same time let
// one player in. The test holds the outbox's table, so the first Register
// stops at its last statement with its rows written and not committed; the
// second, the same address written another way, comes while the first is
// open. The unique index of the blind index makes it wait for the first and
// refuses it EMAIL_TAKEN once the first commits: a look for the address
// before the insert would see nothing uncommitted and let both in.
func TestRegister_oneOfTwoAtOnce(t *testing.T) {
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
		_, err := f.api.Register(f.ctx, &playerv1.RegisterRequest{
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
	if code, reason := codeAndReason(got[second]); code != codes.AlreadyExists || reason != grpcapi.ReasonEmailTaken {
		t.Fatalf("the second registration of the email = %v, want ALREADY_EXISTS %s", got[second], grpcapi.ReasonEmailTaken)
	}
	players := f.count(`SELECT count(*) FROM player.players WHERE brand_id = $1`, f.brand)
	indexed := f.count(`SELECT count(*) FROM player.player_index WHERE brand_id = $1`, f.brand)
	if players != 1 || indexed != 1 || len(f.events(second)) != 0 {
		t.Fatalf("the brand has %d players and %d indexes, the second %d events; want 1, 1 and none", players, indexed, len(f.events(second)))
	}
}

// waitDeadline bounds every wait of these tests for the database to reach a
// state; the state comes in milliseconds, the deadline is only for a test
// that would otherwise hang.
const waitDeadline = 30 * time.Second

// waitForLockWaits polls pg_stat_activity until at least n sessions of the
// test's database wait for a lock.
func (f *fixture) waitForLockWaits(n int) {
	f.t.Helper()
	for deadline := time.Now().Add(waitDeadline); ; time.Sleep(10 * time.Millisecond) {
		waiting := f.count(`
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`)
		if waiting >= n {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("%d sessions wait for a lock after %s, want %d", waiting, waitDeadline, n)
		}
	}
}
