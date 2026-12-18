package app_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/profile"
	"github.com/MoloF/pocketbook/internal/player/store"
	"github.com/MoloF/pocketbook/internal/player/store/playerdb"
	"github.com/MoloF/pocketbook/pkg/ids"
)

// testRealm is the issuer of the tests' links.
const testRealm = "http://keycloak.test/realms/pocketbook"

// newLogin is a link to a new user of the test realm.
func newLogin() *playerv1.Login {
	return &playerv1.Login{Issuer: testRealm, UserId: uuid.Must(uuid.NewV7()).String()}
}

// recordLogin links the player of the fixture's brand to the user.
func (f *fixture) recordLogin(player uuid.UUID, login *playerv1.Login) error {
	f.t.Helper()
	_, err := f.api.RecordLogin(f.ctx, &playerv1.RecordLoginRequest{BrandId: f.brand.String(), PlayerId: player.String(), Login: login})
	return err
}

// A repeat of an unfinished sign-up gets the link the first one recorded,
// so that BFF sets its user's password by its id instead of searching for
// it.
func TestRegister_repeatGetsLogin(t *testing.T) {
	f := newFixture(t)
	key, email := newKey(), marker("email")+"@example.test"
	first, err := f.signUp(key, "First", email)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetLogin() != nil {
		t.Fatalf("a new registration answered the link %v, want none", first.GetLogin())
	}
	login := newLogin()
	if err := f.recordLogin(uuid.MustParse(first.GetProfile().GetPlayerId()), login); err != nil {
		t.Fatal(err)
	}
	again, err := f.signUp(key, "First", email)
	if err != nil || !proto.Equal(again.GetLogin(), login) {
		t.Fatalf("the repeat answered the link %v, %v; want %v", again.GetLogin(), err, login)
	}
}

// RecordLogin refuses a link that is not one, a player that is not there, an
// erased one, and a user that is another player's login: the table keeps
// one user a player and one player a user of a realm.
func TestRecordLogin(t *testing.T) {
	f := newFixture(t)
	player := f.register(marker("email") + "@example.test")
	for _, bad := range []*playerv1.Login{
		nil,
		{Issuer: "keycloak.test/realms/pocketbook", UserId: "a-user"},
		{Issuer: testRealm},
	} {
		if err := f.recordLogin(player, bad); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("RecordLogin of %v: %v, want INVALID_ARGUMENT", bad, err)
		}
	}
	if err := f.recordLogin(uuid.Must(uuid.NewV7()), newLogin()); status.Code(err) != codes.NotFound {
		t.Fatalf("RecordLogin of nobody: %v, want NOT_FOUND", err)
	}

	taken := newLogin()
	if err := f.recordLogin(player, taken); err != nil {
		t.Fatal(err)
	}
	other := f.register(marker("email") + "@example.test")
	if err := f.recordLogin(other, taken); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("RecordLogin of the user of another player: %v, want ALREADY_EXISTS", err)
	}
	if err := f.recordLogin(other, &playerv1.Login{Issuer: "http://another.test/realms/pocketbook", UserId: taken.GetUserId()}); err != nil {
		t.Fatalf("RecordLogin of the same id in another realm: %v, want it taken", err)
	}

	f.erase(player)
	if err := f.recordLogin(player, newLogin()); status.Code(err) != codes.NotFound {
		t.Fatalf("RecordLogin of an erased player: %v, want NOT_FOUND", err)
	}
}

// A link belongs to its player's brand. RecordLogin with another brand
// answers NOT_FOUND and links nothing; the query of the link finds no row
// for another brand, which the store reads as no link, and Erase with
// another brand answers NOT_FOUND rather than the link.
func TestRecordLogin_brandOfPlayer(t *testing.T) {
	f := newFixture(t)
	player := f.register(marker("email") + "@example.test")
	login := newLogin()
	if err := f.recordLogin(player, login); err != nil {
		t.Fatal(err)
	}
	other := uuid.Must(uuid.NewV7())
	_, err := f.api.RecordLogin(f.ctx, &playerv1.RecordLoginRequest{BrandId: other.String(), PlayerId: player.String(), Login: newLogin()})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("RecordLogin with another brand: %v, want NOT_FOUND", err)
	}
	if _, err := playerdb.New().GetLogin(f.ctx, f.pool, playerdb.GetLoginParams{PlayerID: player, BrandID: other}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("GetLogin with another brand: %v, want no row", err)
	}
	if found, err := store.FindLogin(f.ctx, f.pool, ids.BrandID{UUID: other}, ids.PlayerID{UUID: player}); err != nil || found != nil {
		t.Fatalf("the link of the player in another brand: %v, %v; want none", found, err)
	}
	erased, err := f.api.Erase(f.ctx, &playerv1.EraseRequest{BrandId: other.String(), PlayerId: player.String()})
	if status.Code(err) != codes.NotFound || erased.GetLogin() != nil {
		t.Fatalf("Erase with another brand: %v, %v; want NOT_FOUND and no link", erased.GetLogin(), err)
	}
	found, err := store.FindLogin(f.ctx, f.pool, ids.BrandID{UUID: f.brand}, ids.PlayerID{UUID: player})
	if err != nil || found == nil || *found != (profile.Login{Issuer: login.GetIssuer(), UserID: login.GetUserId()}) {
		t.Fatalf("the link of the player in its brand: %v, %v; want %v, not replaced by the call of another brand", found, err, login)
	}
}

// FinishRegistration of a player that is not there, or erased, is
// NOT_FOUND.
func TestFinishRegistration_notFound(t *testing.T) {
	f := newFixture(t)
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: uuid.Must(uuid.NewV7()).String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of nobody: %v, want NOT_FOUND", err)
	}
	erased := f.register(marker("email") + "@example.test")
	f.erase(erased)
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: erased.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of an erased player: %v, want NOT_FOUND", err)
	}
}

// FinishRegistration finishes only a live registration. One erased before
// its login was made, when a later sign-up took its email after its time to
// live while the repeat of its own sign-up was making the login, is
// NOT_FOUND, so that BFF answers 503 rather than 201 for a player that is
// gone, and its tombstone is never finished.
func TestFinishRegistration_erased(t *testing.T) {
	f := newFixture(t)
	answer, err := f.signUp(newKey(), "Erased Before Its Login", marker("email")+"@example.test")
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.MustParse(answer.GetProfile().GetPlayerId())
	f.erase(id)
	if _, err := f.api.FinishRegistration(f.ctx, &playerv1.FinishRegistrationRequest{BrandId: f.brand.String(), PlayerId: id.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("FinishRegistration of a registration erased before its login: %v, want NOT_FOUND", err)
	}
	var finished bool
	if err := f.pool.QueryRow(f.ctx, `SELECT login_made_at IS NOT NULL FROM player.players WHERE player_id = $1`, id).Scan(&finished); err != nil {
		t.Fatal(err)
	}
	if finished {
		t.Fatal("the tombstone of an erased registration is marked finished")
	}
}
