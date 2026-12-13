package player

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/playerdb"
)

// testRealm is the issuer of the links of the tests.
const testRealm = "http://keycloak.test/realms/pocketbook"

// newLogin is a link to a new user of the test realm.
func newLogin() *playerv1.Login {
	return &playerv1.Login{Issuer: testRealm, UserId: uuid.Must(uuid.NewV7()).String()}
}

// recordLogin links the player of the fixture's brand to the user.
func (f *fixture) recordLogin(player uuid.UUID, login *playerv1.Login) error {
	f.t.Helper()
	_, err := f.service.RecordLogin(f.ctx, &playerv1.RecordLoginRequest{BrandId: f.brand.String(), PlayerId: player.String(), Login: login})
	return err
}

// Round 4 of T-0015 (the owner's option i, refined): the link of a player to
// its user in Keycloak is recorded as soon as BFF has made the user, in the
// table player_logins, and the erasure answers it, a repeated erasure too,
// so that BFF removes the user by its id and never searches the realm for
// it. A later link replaces the first.
func TestTheErasureAnswersTheRecordedLogin(t *testing.T) {
	f := newFixture(t)
	player := f.register(marker("email") + "@example.test")
	first, login := newLogin(), newLogin()
	if err := f.recordLogin(player, first); err != nil {
		t.Fatal(err)
	}
	if err := f.recordLogin(player, login); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		erased, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: player.String()})
		if err != nil || !proto.Equal(erased.GetLogin(), login) {
			t.Fatalf("erasure %d answered %v, %v; want the link recorded last, %v", i+1, erased.GetLogin(), err, login)
		}
	}
	never := f.register(marker("email") + "@example.test")
	if erased, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: never.String()}); err != nil || erased.GetLogin() != nil {
		t.Fatalf("the erasure of a player with no link answered %v, %v; want none", erased.GetLogin(), err)
	}
}

// A repeat of an unfinished sign-up gets the link the first one recorded,
// so that BFF sets the password of its user by its id instead of searching
// for it.
func TestARepeatOfTheSignUpGetsTheRecordedLogin(t *testing.T) {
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
// erased one, and a user that is the login of another player: the table
// keeps one user a player and one player a user of a realm.
func TestRecordLoginIsChecked(t *testing.T) {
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

	if _, err := f.service.Erase(f.ctx, &playerv1.EraseRequest{BrandId: f.brand.String(), PlayerId: player.String()}); err != nil {
		t.Fatal(err)
	}
	if err := f.recordLogin(player, newLogin()); status.Code(err) != codes.NotFound {
		t.Fatalf("RecordLogin of an erased player: %v, want NOT_FOUND", err)
	}
}

// Review #5 of T-0015: a link belongs to the brand of its player. RecordLogin
// with another brand answers NOT_FOUND and links nothing, and GetLogin with
// another brand finds no link, which answer turns into NOT_FOUND and loginOf
// into none.
func TestALinkIsOfTheBrandOfItsPlayer(t *testing.T) {
	f := newFixture(t)
	player := f.register(marker("email") + "@example.test")
	login := newLogin()
	if err := f.recordLogin(player, login); err != nil {
		t.Fatal(err)
	}
	other := uuid.Must(uuid.NewV7())
	_, err := f.service.RecordLogin(f.ctx, &playerv1.RecordLoginRequest{BrandId: other.String(), PlayerId: player.String(), Login: newLogin()})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("RecordLogin with another brand: %v, want NOT_FOUND", err)
	}
	q := playerdb.New()
	if _, err := q.GetLogin(f.ctx, f.pool, playerdb.GetLoginParams{PlayerID: player, BrandID: other}); !errors.Is(err, pgx.ErrNoRows) || status.Code(answer(err)) != codes.NotFound {
		t.Fatalf("GetLogin with another brand: %v, want no row, NOT_FOUND", err)
	}
	if found, err := loginOf(f.ctx, q, f.pool, player, other); err != nil || found != nil {
		t.Fatalf("the link of the player in another brand: %v, %v; want none", found, err)
	}
	if found, err := loginOf(f.ctx, q, f.pool, player, f.brand); err != nil || !proto.Equal(found, login) {
		t.Fatalf("the link of the player in its brand: %v, %v; want %v, not replaced by the call of another brand", found, err, login)
	}
}
