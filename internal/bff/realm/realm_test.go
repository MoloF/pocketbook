package realm

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// A player's login keeps nothing personal: its representation names the
// player_id as the user name, the password, the players' group and nothing
// else, no email, no name, no attribute, and the user becomes a member of its
// brand. The player then signs in by its player_id; a wrong password and an
// unknown login are the same refusal.
func TestMakeLogin_noPersonalData(t *testing.T) {
	ctx := testContext(t)
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player, brand := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, player, "the password", brand); err != nil {
		t.Fatalf("create: %v", err)
	}
	if len(keycloak.made) != 1 {
		t.Fatalf("the realm made %d users, want 1", len(keycloak.made))
	}
	made := keycloak.made[0]
	keys := make([]string, 0, len(made))
	for key := range made {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"credentials", "enabled", "groups", "username"}) || made["username"] != player {
		t.Fatalf("the user is %v, want the player_id as its user name with its password and group, and nothing else", made)
	}
	if members := keycloak.members[brand]; len(members) != 1 || members[0] != keycloak.idOf(player) {
		t.Fatalf("the members of the brand are %v, want the user of the player", members)
	}

	token, err := admin.SignIn(ctx, player, "the password")
	if err != nil || token.AccessToken != "token-of-"+player || token.TokenType != "Bearer" {
		t.Fatalf("signIn = %+v, %v, want the token of the player", token, err)
	}
	for _, wrong := range []struct{ user, password string }{{player, "another password"}, {uuid.Must(uuid.NewV7()).String(), "the password"}} {
		if _, err := admin.SignIn(ctx, wrong.user, wrong.password); !errors.Is(err, ErrWrongCredentials) {
			t.Errorf("signIn(%s) = %v, want ErrWrongCredentials", wrong.user, err)
		}
	}
}

// An erased player's user is found by its user name and removed; a user
// removed before is no error, so a repeat of DELETE /me ends in 204. A realm
// that refuses is an error that names neither the secret nor the token.
func TestRemove(t *testing.T) {
	ctx := testContext(t)
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, player, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	if err := admin.Remove(ctx, player); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if keycloak.idOf(player) != "" {
		t.Fatal("the user is still in the realm")
	}
	if err := admin.Remove(ctx, player); err != nil {
		t.Fatalf("remove of a user removed before: %v", err)
	}

	other := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, other, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	keycloak.failDelete = http.StatusInternalServerError
	if err := admin.Remove(ctx, other); err == nil || !strings.Contains(err.Error(), "status 500") {
		t.Fatalf("remove from a failing realm = %v, want the status", err)
	}
	wrong := keycloak.client("another-secret-of-the-test")
	defer wrong.Close()
	err := wrong.Remove(ctx, other)
	if err == nil || strings.Contains(err.Error(), "another-secret") || strings.Contains(err.Error(), "admin-token") {
		t.Fatalf("remove with a wrong secret = %v, want an error without the secret", err)
	}
}

// A user the realm does not have was removed before only when the realm says
// so. A realm that is not there, a wrong BFF_KEYCLOAK_ADMIN_URL, is a
// failure, and DELETE /me answers 503 instead of 204 with the user left in
// Keycloak.
func TestRemove_missingRealm(t *testing.T) {
	ctx := testContext(t)
	keycloak := newFakeRealm(t)
	right := keycloak.client(realmTestSecret)
	defer right.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, right, player, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	wrongRealm := keycloak.clientOf("pocketbok", realmTestSecret)
	defer wrongRealm.Close()
	err := wrongRealm.Remove(ctx, player)
	if err == nil || !strings.Contains(err.Error(), "Realm not found") {
		t.Fatalf("remove through a realm that is not there = %v, want the 404 of the realm as a failure", err)
	}
	if keycloak.idOf(player) == "" {
		t.Fatal("the user is gone")
	}
	if err := right.Remove(ctx, uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatalf("remove of a user that is not there = %v, want success", err)
	}
}

// Only invalid_grant is a wrong password. A realm that refuses BFF's client,
// invalid_client for a wrong secret, is ErrClientRefused and never
// ErrWrongCredentials, so that BFF answers it 503 and logs it instead of
// telling the player its password is wrong.
func TestGrant_clientRefused(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.SignIn(testContext(t), player, "another password"); !errors.Is(err, ErrWrongCredentials) || errors.Is(err, ErrClientRefused) {
		t.Fatalf("a wrong password: %v, want ErrWrongCredentials", err)
	}
	admin.cfg.SigninSecret = "a wrong secret"
	for name, grant := range map[string]func() error{
		"sign-in": func() error { _, err := admin.SignIn(testContext(t), player, "the password"); return err },
		"refresh": func() error { _, err := admin.Refresh(testContext(t), "refresh-of-"+player); return err },
	} {
		if err := grant(); !errors.Is(err, ErrClientRefused) || errors.Is(err, ErrWrongCredentials) {
			t.Fatalf("a %s with a wrong secret of the client: %v, want ErrClientRefused", name, err)
		}
	}
}

// The sign-in gives a short access token and a long refresh token, and the
// refresh token renews both. A refresh token the realm does not take is
// ErrWrongCredentials.
func TestRefresh(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	first, err := admin.SignIn(testContext(t), player, "the password")
	if err != nil || first.RefreshToken == "" || first.RefreshExpiresIn == 0 {
		t.Fatalf("signIn = %+v, %v; want a refresh token with its lifetime", first, err)
	}
	renewed, err := admin.Refresh(testContext(t), first.RefreshToken)
	if err != nil || renewed.AccessToken != "renewed-of-"+player || renewed.RefreshToken == "" {
		t.Fatalf("refresh = %+v, %v; want new tokens of the player", renewed, err)
	}
	if _, err := admin.Refresh(testContext(t), "not a refresh token"); !errors.Is(err, ErrWrongCredentials) {
		t.Fatalf("refresh of a token the realm does not take: %v, want ErrWrongCredentials", err)
	}
}

// A repeat of a sign-up whose login was made, and whose registration did not
// finish, finds the login there already: the login takes the repeat's
// password and stays one user, a member of its brand.
func TestMakeLogin_unfinishedSignUp(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the first password", brandA); err != nil {
		t.Fatal(err)
	}
	if err := createLogin(testContext(t), admin, player, "the password of the repeat", brandA); err != nil {
		t.Fatalf("create of a login made before: %v", err)
	}
	if _, err := admin.SignIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
	if _, err := admin.SignIn(testContext(t), player, "the first password"); !errors.Is(err, ErrWrongCredentials) {
		t.Fatalf("a sign-in with the first password: %v, want ErrWrongCredentials", err)
	}
	keycloak.mu.Lock()
	defer keycloak.mu.Unlock()
	if len(keycloak.users) != 1 {
		t.Fatalf("the realm has %d users, want one login", len(keycloak.users))
	}
}

// A login that cannot be made a member of its brand stays: MakeLogin answers
// the error, the realm removes nothing, and the sign-up's repeat makes the
// same login a member and signs it in.
func TestMakeLogin_failedMembership(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	keycloak.mu.Lock()
	keycloak.failMembers = http.StatusInternalServerError
	keycloak.mu.Unlock()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err == nil {
		t.Fatal("create with a membership that fails = nil, want an error")
	}
	id := keycloak.idOf(player)
	keycloak.mu.Lock()
	deletes := len(keycloak.deletes)
	keycloak.failMembers = 0
	keycloak.mu.Unlock()
	if id == "" || deletes != 0 {
		t.Fatalf("after a membership that failed the login is %q and the realm got %d deletes, want the login kept", id, deletes)
	}
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatalf("the repeat of the sign-up: %v", err)
	}
	if _, err := admin.SignIn(testContext(t), player, "the password"); err != nil {
		t.Fatalf("a sign-in after the repeat: %v", err)
	}
	keycloak.mu.Lock()
	defer keycloak.mu.Unlock()
	if keycloak.idOfLocked(player) != id || !slices.Contains(keycloak.members[brandA], id) {
		t.Fatalf("after the repeat the login is %q and the brand has %v, want the same login %s a member", keycloak.idOfLocked(player), keycloak.members[brandA], id)
	}
}

// Two repeats of one sign-up run at once and get the same player. One makes
// the login and its membership and finishes the registration; the other
// finds the login made, sets its password and fails at the membership. The
// login the first one finished with must stay a member of its brand and sign
// in: removing it would leave a finished player without a login, refused at
// the sign-in and at the sign-up for good.
func TestMakeLogin_failedRepeatKeepsLogin(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	id := keycloak.idOf(player)
	keycloak.mu.Lock()
	keycloak.failMembers = http.StatusInternalServerError
	keycloak.mu.Unlock()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err == nil {
		t.Fatal("the repeat whose membership fails = nil, want an error")
	}
	if _, err := admin.SignIn(testContext(t), player, "the password"); err != nil {
		t.Fatalf("the login the first sign-up finished with does not sign in after the failed repeat: %v", err)
	}
	keycloak.mu.Lock()
	defer keycloak.mu.Unlock()
	if keycloak.idOfLocked(player) != id || len(keycloak.deletes) != 0 || !slices.Contains(keycloak.members[brandA], id) {
		t.Fatalf("after the failed repeat the login is %q, the realm got %d deletes and the brand has %v; want %s kept, a member", keycloak.idOfLocked(player), len(keycloak.deletes), keycloak.members[brandA], id)
	}
}

// The brand's organization is read before the sign-up writes anything. A 404
// that names the organization is no brand; a 404 of a realm that is not
// there is a failure.
func TestBrandExists(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	if exists, err := admin.BrandExists(testContext(t), brandA); err != nil || !exists {
		t.Fatalf("brandExists of a brand of the realm = %v, %v; want true", exists, err)
	}
	if exists, err := admin.BrandExists(testContext(t), uuid.Must(uuid.NewV7()).String()); err != nil || exists {
		t.Fatalf("brandExists of a brand the realm does not have = %v, %v; want false", exists, err)
	}
	other := keycloak.clientOf("another", realmTestSecret)
	defer other.Close()
	if _, err := other.BrandExists(testContext(t), brandA); err == nil {
		t.Fatal("brandExists in a realm that is not there = nil error, want a failure")
	}
}

// A login whose id player-service recorded is reached by that id. The
// sign-up's repeat sets its password and the erasure removes it with no
// search of the realm, which the fine-grained permissions make slow, and no
// second user.
func TestMakeLogin_knownID(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	var recorded string
	if _, err := admin.MakeLogin(testContext(t), player, "the first password", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil }); err != nil {
		t.Fatal(err)
	}
	if recorded == "" || recorded != keycloak.idOf(player) {
		t.Fatalf("the id recorded is %q, want the id of the user made, %q", recorded, keycloak.idOf(player))
	}
	searchesBefore, creationsBefore := keycloak.counts()
	searched, err := admin.MakeLogin(testContext(t), player, "the password of the repeat", brandA, recorded, func(context.Context, string) error {
		t.Fatal("a known login was recorded again")
		return nil
	})
	if err != nil || searched {
		t.Fatalf("the repeat with the stored id: searched %v, %v; want no search", searched, err)
	}
	if _, err := admin.SignIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
	if err := admin.RemoveLogin(testContext(t), recorded); err != nil {
		t.Fatal(err)
	}
	searches, creations := keycloak.counts()
	if searches != searchesBefore || creations != creationsBefore || keycloak.idOf(player) != "" {
		t.Fatalf("with the stored id the realm got %d searches and %d users more and still has %q, want none, none and the login gone",
			searches-searchesBefore, creations-creationsBefore, keycloak.idOf(player))
	}
}

// The fallback: a login made by a sign-up that failed before its id was
// recorded is found by a search of its user name, reported as searched, and
// its id is recorded then.
func TestMakeLogin_searched(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the first password", brandA); err != nil {
		t.Fatal(err)
	}
	var recorded string
	searched, err := admin.MakeLogin(testContext(t), player, "the password of the repeat", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil })
	if err != nil || !searched || recorded != keycloak.idOf(player) {
		t.Fatalf("a repeat with no stored id: searched %v, recorded %q, %v; want the login found by a search and its id %q recorded", searched, recorded, err, keycloak.idOf(player))
	}
	if _, err := admin.SignIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
}

// A retry after the id was recorded and the membership failed: the first
// sign-up made the login, recorded its id and failed at the membership; the
// repeat reaches the login by the recorded id, makes it a member and makes
// no user and no search.
func TestMakeLogin_retryKnownID(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	keycloak.mu.Lock()
	keycloak.failMembers = http.StatusInternalServerError
	keycloak.mu.Unlock()
	var recorded string
	if _, err := admin.MakeLogin(testContext(t), player, "the password", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil }); err == nil {
		t.Fatal("a sign-up whose membership fails = nil, want an error")
	}
	if recorded == "" {
		t.Fatal("the id of the login was not recorded before the membership")
	}
	keycloak.mu.Lock()
	keycloak.failMembers = 0
	keycloak.mu.Unlock()
	searchesBefore, creationsBefore := keycloak.counts()
	recordedAgain := false
	if _, err := admin.MakeLogin(testContext(t), player, "the password", brandA, recorded, func(context.Context, string) error { recordedAgain = true; return nil }); err != nil || recordedAgain {
		t.Fatalf("the repeat: recorded a login again %v, %v; want the stored one used", recordedAgain, err)
	}
	searches, creations := keycloak.counts()
	keycloak.mu.Lock()
	member := slices.Contains(keycloak.members[brandA], recorded)
	keycloak.mu.Unlock()
	if searches != searchesBefore || creations != creationsBefore || !member {
		t.Fatalf("the repeat made %d searches and %d users, and the login is a member: %v; want none, none and a member", searches-searchesBefore, creations-creationsBefore, member)
	}
}

// A recorded id whose login the realm no longer has, removed by hand, is a
// login to make anew; its new id is recorded.
func TestMakeLogin_lostID(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	var recorded string
	searched, err := admin.MakeLogin(testContext(t), player, "the password", brandA, uuid.Must(uuid.NewV7()).String(), func(_ context.Context, id string) error { recorded = id; return nil })
	if err != nil || searched || recorded == "" || recorded != keycloak.idOf(player) {
		t.Fatalf("a lost login: searched %v, recorded %q, %v; want a new login %q recorded with no search", searched, recorded, err, keycloak.idOf(player))
	}
}

// A link that cannot be recorded stops the sign-up before the membership.
// The user stays, unlinked, for the repeat to find by a search; a member
// that player-service cannot link would be a login a repeat might not reach
// by its id.
func TestMakeLogin_failedRecord(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	unavailable := errors.New("player-service is unavailable")
	_, err := admin.MakeLogin(testContext(t), player, "the password", brandA, "", func(context.Context, string) error { return unavailable })
	if !errors.Is(err, unavailable) {
		t.Fatalf("a sign-up whose link is not recorded = %v, want the error of the record", err)
	}
	keycloak.mu.Lock()
	members := slices.Clone(keycloak.members[brandA])
	keycloak.mu.Unlock()
	if len(members) != 0 {
		t.Fatalf("the brand has the members %v, want none: the membership comes after the link", members)
	}
}

// DELETE /session ends its refresh token's session in the realm, and the
// token is refused from then on; a session over already is ended. The
// refresh and the logout go through the client that issued the token, which
// its azp names: the staff client for a staff token, the sign-in client for
// any other.
func TestLogout(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	signed, err := admin.SignIn(testContext(t), player, "the password")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, token, client string
	}{
		{name: "a player", token: signed.RefreshToken, client: "pocketbook-bff-signin"},
		{name: "the staff", token: staffRefreshToken, client: staffClient},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := admin.Refresh(testContext(t), tt.token); err != nil {
				t.Fatalf("refresh before the logout: %v, want new tokens through %s", err, tt.client)
			}
			if err := admin.Logout(testContext(t), tt.token); err != nil {
				t.Fatalf("logout: %v", err)
			}
			keycloak.mu.Lock()
			through := keycloak.ended[tt.token]
			keycloak.mu.Unlock()
			if through != tt.client {
				t.Errorf("the session was ended through %q, want %s", through, tt.client)
			}
			if _, err := admin.Refresh(testContext(t), tt.token); !errors.Is(err, ErrWrongCredentials) {
				t.Errorf("refresh after the logout: %v, want ErrWrongCredentials", err)
			}
			if err := admin.Logout(testContext(t), tt.token); err != nil {
				t.Errorf("a second logout: %v, want nil: the session is over", err)
			}
		})
	}
	admin.cfg.StaffSecret = "a wrong secret"
	if err := admin.Logout(testContext(t), staffRefreshToken); !errors.Is(err, ErrClientRefused) {
		t.Errorf("a logout with a wrong secret of the client: %v, want ErrClientRefused", err)
	}
}

// A staff sign-in's code is traded through the staff client, with its
// secret, the sign-in's verifier and the callback's address, for the tokens
// and the ID token. A code with another verifier, or used twice, is
// ErrWrongCredentials.
func TestExchangeCode(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	keycloak.mu.Lock()
	keycloak.codes["the-code"] = "the-verifier"
	keycloak.codes["another-code"] = "the-verifier"
	keycloak.mu.Unlock()
	tokens, idToken, err := admin.ExchangeCode(testContext(t), "the-code", "the-verifier")
	if err != nil || tokens.AccessToken != "token-of-the-staff" || tokens.RefreshToken != staffRefreshToken || idToken != "id-of-the-staff" {
		t.Fatalf("exchangeCode = %+v, %q, %v; want the tokens and the ID token of the staff", tokens, idToken, err)
	}
	if _, _, err := admin.ExchangeCode(testContext(t), "the-code", "the-verifier"); !errors.Is(err, ErrWrongCredentials) {
		t.Errorf("the same code again: %v, want ErrWrongCredentials", err)
	}
	if _, _, err := admin.ExchangeCode(testContext(t), "another-code", "another-verifier"); !errors.Is(err, ErrWrongCredentials) {
		t.Errorf("a code with another verifier: %v, want ErrWrongCredentials", err)
	}
}

// A refresh token goes back to the realm through the client its azp names
// when that is the staff client, and through the players' sign-in client
// otherwise: a player's token, another client's, one without azp, or no JWT
// at all, which the realm then refuses itself. Only the claim decides, read
// from a JWT of three parts.
func TestClientOf(t *testing.T) {
	admin := newFakeRealm(t).client(realmTestSecret)
	defer admin.Close()
	jwt := func(payload string) string {
		return "eyJhbGciOiJIUzUxMiJ9." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".c2lnbmF0dXJl"
	}
	for _, tt := range []struct {
		name, token, client, secret string
	}{
		{name: "a token of the staff", token: staffRefreshToken, client: staffClient, secret: staffTestSecret},
		{name: "a token of a player", token: jwt(`{"azp":"pocketbook-bff-signin","typ":"Refresh"}`), client: signin, secret: signinTestSecret},
		{name: "a token of another client", token: jwt(`{"azp":"pocketbook-dev","typ":"Refresh"}`), client: signin, secret: signinTestSecret},
		{name: "a token without azp", token: jwt(`{"typ":"Refresh"}`), client: signin, secret: signinTestSecret},
		{name: "a token whose azp is no string", token: jwt(`{"azp":["pocketbook-bff-staff"]}`), client: signin, secret: signinTestSecret},
		{name: "no JWT", token: "refresh-of-a-player", client: signin, secret: signinTestSecret},
		{name: "the staff in a payload that is no base64url", token: "eyJhbGciOiJIUzUxMiJ9." + base64.RawURLEncoding.EncodeToString([]byte(`{"azp":"pocketbook-bff-staff"}`)) + "=.c2ln", client: signin, secret: signinTestSecret},
		{name: "the staff in a token of four parts", token: staffRefreshToken + ".more", client: signin, secret: signinTestSecret},
		{name: "the staff in a token of two parts", token: staffRefreshToken[:strings.LastIndex(staffRefreshToken, ".")], client: signin, secret: signinTestSecret},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if client, secret := admin.clientOf(tt.token); client != tt.client || secret != tt.secret {
				t.Errorf("clientOf = %s with its secret %t, want %s", client, secret == tt.secret, tt.client)
			}
		})
	}
}

// A realm that trades a code for tokens without an ID token holds their
// session all the same: ExchangeCode says ErrNoIDToken and gives the tokens,
// so that the callback ends that session.
func TestExchangeCode_noIDToken(t *testing.T) {
	keycloak := newFakeRealm(t)
	admin := keycloak.client(realmTestSecret)
	defer admin.Close()
	keycloak.mu.Lock()
	keycloak.codes[codeWithoutIDToken] = "the-verifier"
	keycloak.mu.Unlock()
	tokens, idToken, err := admin.ExchangeCode(testContext(t), codeWithoutIDToken, "the-verifier")
	if !errors.Is(err, ErrNoIDToken) || idToken != "" || tokens.RefreshToken != staffRefreshToken {
		t.Fatalf("exchangeCode = %+v, %q, %v; want ErrNoIDToken with the refresh token of the session", tokens, idToken, err)
	}
}
