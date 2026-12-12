package player

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// signUp registers a player of the brand with the key, as BFF does before it
// makes the login, and returns the answer and the error.
func (f *fixture) signUp(key, name, email string) (*playerv1.RegisterResponse, error) {
	f.t.Helper()
	return f.service.Register(f.ctx, &playerv1.RegisterRequest{
		BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String(),
		FullName: name, Email: email, Currency: "USD", IdempotencyKey: key,
	})
}

// found is the player FindPlayer finds by the email, uuid.Nil for none.
func (f *fixture) found(email string) uuid.UUID {
	f.t.Helper()
	got, err := f.service.FindPlayer(f.ctx, &playerv1.FindPlayerRequest{BrandId: f.brand.String(), Email: email})
	if status.Code(err) == codes.NotFound {
		return uuid.Nil
	}
	if err != nil {
		f.t.Fatalf("FindPlayer: %v", err)
	}
	return uuid.MustParse(got.GetPlayerId())
}

// PR-100308: a registration is written first and finished once BFF has made
// the login. Until then the player is not found by its email; a repeat of
// the sign-up with the same key answers the registration it started, with
// its own profile, whatever player_id and name the repeat brings, and leaves
// no second player; once finished, the email is taken for every key.
func TestARepeatOfTheSignUpAnswersTheRegistrationItStarted(t *testing.T) {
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
	var players, reads int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.players WHERE brand_id = $1`, f.brand).Scan(&players); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.access_audit WHERE player_id = $1`, id).Scan(&reads); err != nil {
		t.Fatal(err)
	}
	if players != 1 || reads != 1 {
		t.Fatalf("after a repeat the brand has %d players and the journal %d reads, want 1 and 1", players, reads)
	}

	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); err != nil {
		t.Fatalf("FinishRegistration of a finished registration: %v, want the same empty answer", err)
	}
	if got := f.found(email); got != id {
		t.Fatalf("a finished registration: FindPlayer found %s, want %s", got, id)
	}
	if _, err := f.signUp(key, "First Name", email); reasonOfStatus(status.Convert(err)) != ReasonEmailTaken {
		t.Fatalf("a sign-up with the key of a finished registration: %v, want EMAIL_TAKEN", err)
	}
}

// PR-100308: only the key that started a registration finishes it. Another
// key gets EMAIL_TAKEN while the registration is young, and the registration
// stays as it was.
func TestAnotherKeyCannotTakeAnUnfinishedRegistration(t *testing.T) {
	f := newFixture(t)
	email := marker("email") + "@example.test"
	first, err := f.signUp(newKey(), "Owner", email)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.signUp(newKey(), "Somebody Else", email); reasonOfStatus(status.Convert(err)) != ReasonEmailTaken {
		t.Fatalf("another key while the registration is young: %v, want EMAIL_TAKEN", err)
	}
	profile, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: first.GetProfile().GetPlayerId()})
	if err != nil || profile.GetProfile().GetFullName() != "Owner" {
		t.Fatalf("the registration after another key: %v, %v; want it as it was", profile, err)
	}
}

// PR-100308: an unfinished registration older than its time to live gives
// its email up. The next sign-up erases it as DELETE /me erases a player,
// with its tombstone and its event, and takes the email. A finished
// registration never expires.
func TestAnExpiredRegistrationGivesItsEmailUp(t *testing.T) {
	f := newFixture(t)
	f.service.signupTTL = 50 * time.Millisecond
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
	if _, err := f.service.GetProfile(f.ctx, &playerv1.GetProfileRequest{BrandId: f.brand.String(), PlayerId: staleID.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("the expired registration after another sign-up: %v, want it erased", err)
	}
	var keys int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM player.player_keys WHERE player_id = $1`, staleID).Scan(&keys); err != nil {
		t.Fatal(err)
	}
	events := f.events(staleID)
	if keys != 0 || len(events) != 2 || !events[1].GetDeleted() || events[1].GetEnvelope().GetEntityVersion() != 2 {
		t.Fatalf("the expired registration keeps %d keys and has %d events, want its key gone and its tombstone at version 2", keys, len(events))
	}
	if fresh.GetProfile().GetPlayerId() == staleID.String() || fresh.GetProfile().GetFullName() != "Fresh" {
		t.Fatalf("the new sign-up answered %v, want a new player", fresh.GetProfile())
	}
	if _, err := f.signUp(newKey(), "Other", kept); reasonOfStatus(status.Convert(err)) != ReasonEmailTaken {
		t.Fatalf("a sign-up with the email of a finished registration past the time to live: %v, want EMAIL_TAKEN", err)
	}
	if got := f.found(kept); got != keptID {
		t.Fatalf("the finished registration: FindPlayer found %s, want %s", got, keptID)
	}
}

// PR-100308: the service keeps only the SHA-256 of the key of a sign-up, and
// drops it once the registration is finished.
func TestOnlyTheHashOfTheKeyIsKept(t *testing.T) {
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
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id}); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(f.ctx, `SELECT signup_key_hash FROM player.players WHERE player_id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != nil {
		t.Fatalf("a finished registration keeps the hash of its key: %x", stored)
	}
}

// FinishRegistration of a player that is not there, or erased, is NOT_FOUND;
// a sign-up without a key is refused before anything is written.
func TestFinishRegistrationAndTheKeyAreChecked(t *testing.T) {
	f := newFixture(t)
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of nobody: %v, want NOT_FOUND", err)
	}
	erased := f.register(marker("email") + "@example.test")
	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: erased.String()}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: erased.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of an erased player: %v, want NOT_FOUND", err)
	}
	for _, key := range []string{"", string(bytes.Repeat([]byte("k"), maxIdempotencyKeyBytes+1))} {
		if _, err := f.signUp(key, "No Key", marker("email")+"@example.test"); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("a sign-up with a key of %d bytes: %v, want INVALID_ARGUMENT", len(key), err)
		}
	}
}
