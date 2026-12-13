package bff

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// fakeRealm is the realm as BFF uses it: a token for the client credentials
// of its service account and for the password of a user through its
// sign-in client, the users it makes, finds and deletes, and the members of
// its organizations. Another realm than pocketbook is not there.
type fakeRealm struct {
	*httptest.Server
	mu sync.Mutex
	// users are by their id; made are the representations of the users it
	// made, as they came.
	users   map[string]fakeUser
	made    []map[string]any
	members map[string][]string
	deletes []string
	// failDelete answers every DELETE with this status when it is set.
	failDelete int
	// orgs are the organizations the realm has.
	orgs map[string]bool
	// failMembers answers every membership with this status when it is set.
	failMembers int
	// searches and creations count the searches of users by their name and
	// the users made.
	searches, creations int
	// ended are the refresh tokens whose sessions the logout ended, by the
	// client the logout came through.
	ended map[string]string
	// codes are the codes of sign-ins of the staff, each with its verifier.
	codes map[string]string
}

type fakeUser struct {
	username, password string
}

// codeWithoutIDToken is a code the fake realm trades without an ID token,
// as a realm whose client of the staff does not ask for openid does.
const codeWithoutIDToken = "code-without-an-id-token"

const (
	realmTestSecret  = "realm-secret-of-the-test"
	signinTestSecret = "signin-secret-of-the-test"
	staffTestSecret  = "staff-secret-of-the-test"
)

// staffRefreshToken is a refresh token the realm issued through the client
// of the staff, as Keycloak writes one: a JWT whose azp names the client.
// The fake realm reads only that claim of it.
var staffRefreshToken = "eyJhbGciOiJIUzUxMiJ9." + base64.RawURLEncoding.EncodeToString([]byte(`{"azp":"pocketbook-bff-staff","typ":"Refresh"}`)) + ".c2lnbmF0dXJl"

func newFakeRealm(t *testing.T) *fakeRealm {
	t.Helper()
	realm := &fakeRealm{users: map[string]fakeUser{}, members: map[string][]string{}, orgs: map[string]bool{brandA: true, brandB: true}, ended: map[string]string{}, codes: map[string]string{}}
	notFound := func(w http.ResponseWriter, message string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"` + message + `"}`))
	}
	admin := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer admin-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.PathValue("realm") != "pocketbook" {
				notFound(w, "Realm not found.")
				return
			}
			realm.mu.Lock()
			defer realm.mu.Unlock()
			next(w, r)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		form := r.PostForm
		w.Header().Set("Content-Type", "application/json")
		switch {
		case form.Get("grant_type") == "client_credentials" && form.Get("client_id") == "pocketbook-bff-admin" && form.Get("client_secret") == realmTestSecret:
			_, _ = w.Write([]byte(`{"access_token":"admin-token","expires_in":60}`))
		case form.Get("client_id") == "pocketbook-bff-signin" && form.Get("client_secret") != signinTestSecret:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client","error_description":"Invalid client or Invalid client credentials"}`))
		case form.Get("grant_type") == "password" && form.Get("client_id") == "pocketbook-bff-signin":
			realm.mu.Lock()
			defer realm.mu.Unlock()
			for _, user := range realm.users {
				if user.username == form.Get("username") && user.password == form.Get("password") {
					_, _ = w.Write([]byte(`{"access_token":"token-of-` + user.username + `","token_type":"Bearer","expires_in":300,"refresh_token":"refresh-of-` + user.username + `","refresh_expires_in":2592000}`))
					return
				}
			}
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid user credentials"}`))
		case form.Get("client_id") == staffClient && form.Get("client_secret") != staffTestSecret:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client","error_description":"Invalid client or Invalid client credentials"}`))
		case form.Get("grant_type") == "authorization_code" && form.Get("client_id") == staffClient:
			realm.mu.Lock()
			defer realm.mu.Unlock()
			verifier, found := realm.codes[form.Get("code")]
			delete(realm.codes, form.Get("code"))
			if !found || verifier != form.Get("code_verifier") || form.Get("redirect_uri") != "http://bo.localhost:8000/api/staff/callback" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Code not valid"}`))
				return
			}
			if form.Get("code") == codeWithoutIDToken {
				_, _ = w.Write([]byte(`{"access_token":"token-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` + staffRefreshToken + `","refresh_expires_in":1800}`))
				return
			}
			_, _ = w.Write([]byte(`{"access_token":"token-of-the-staff","id_token":"id-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` + staffRefreshToken + `","refresh_expires_in":1800}`))
		case form.Get("grant_type") == "refresh_token" && form.Get("client_id") == staffClient:
			realm.mu.Lock()
			defer realm.mu.Unlock()
			if form.Get("refresh_token") != staffRefreshToken || realm.ended[staffRefreshToken] != "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid refresh token. Token client and authorized client don't match"}`))
				return
			}
			_, _ = w.Write([]byte(`{"access_token":"renewed-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` + staffRefreshToken + `","refresh_expires_in":1800}`))
		case form.Get("grant_type") == "refresh_token" && form.Get("client_id") == "pocketbook-bff-signin":
			realm.mu.Lock()
			defer realm.mu.Unlock()
			if realm.ended[form.Get("refresh_token")] != "" || strings.Contains(form.Get("refresh_token"), ".") {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid refresh token"}`))
				return
			}
			username, _ := strings.CutPrefix(form.Get("refresh_token"), "refresh-of-")
			for _, user := range realm.users {
				if user.username == username {
					_, _ = w.Write([]byte(`{"access_token":"renewed-of-` + username + `","token_type":"Bearer","expires_in":300,"refresh_token":"refresh-of-` + username + `","refresh_expires_in":2592000}`))
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid refresh token"}`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	})
	// The logout of the realm ends the session of a refresh token through
	// the client that issued it, and refuses a token it does not take.
	mux.HandleFunc("POST /logout", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		form := r.PostForm
		secrets := map[string]string{"pocketbook-bff-signin": signinTestSecret, staffClient: staffTestSecret}
		if want, known := secrets[form.Get("client_id")]; !known || form.Get("client_secret") != want {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		token := form.Get("refresh_token")
		realm.mu.Lock()
		defer realm.mu.Unlock()
		staffToken := token == staffRefreshToken
		if realm.ended[token] != "" || staffToken != (form.Get("client_id") == staffClient) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Invalid refresh token"}`))
			return
		}
		realm.ended[token] = form.Get("client_id")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /admin/realms/{realm}/users", admin(func(w http.ResponseWriter, r *http.Request) {
		var rep map[string]any
		body, _ := io.ReadAll(r.Body)
		if json.Unmarshal(body, &rep) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		realm.made = append(realm.made, rep)
		realm.creations++
		for _, user := range realm.users {
			if user.username == rep["username"] {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"errorMessage":"User exists with same username"}`))
				return
			}
		}
		id := uuid.Must(uuid.NewV7()).String()
		password := ""
		if credentials, _ := rep["credentials"].([]any); len(credentials) == 1 {
			password, _ = credentials[0].(map[string]any)["value"].(string)
		}
		username, _ := rep["username"].(string)
		realm.users[id] = fakeUser{username: username, password: password}
		w.Header().Set("Location", realm.URL+"/admin/realms/pocketbook/users/"+id)
		w.WriteHeader(http.StatusCreated)
	}))
	mux.HandleFunc("GET /admin/realms/{realm}/users", admin(func(w http.ResponseWriter, r *http.Request) {
		realm.searches++
		found := []map[string]string{}
		for id, user := range realm.users {
			if user.username == r.URL.Query().Get("username") {
				found = append(found, map[string]string{"id": id, "username": user.username})
			}
		}
		_ = json.NewEncoder(w).Encode(found)
	}))
	mux.HandleFunc("DELETE /admin/realms/{realm}/users/{id}", admin(func(w http.ResponseWriter, r *http.Request) {
		if realm.failDelete != 0 {
			w.WriteHeader(realm.failDelete)
			return
		}
		id := r.PathValue("id")
		realm.deletes = append(realm.deletes, id)
		if _, found := realm.users[id]; !found {
			notFound(w, "User not found")
			return
		}
		delete(realm.users, id)
		w.WriteHeader(http.StatusNoContent)
	}))
	mux.HandleFunc("PUT /admin/realms/{realm}/users/{id}/reset-password", admin(func(w http.ResponseWriter, r *http.Request) {
		user, found := realm.users[r.PathValue("id")]
		var credential struct {
			Value string `json:"value"`
		}
		body, _ := io.ReadAll(r.Body)
		if !found || json.Unmarshal(body, &credential) != nil {
			notFound(w, "User not found")
			return
		}
		user.password = credential.Value
		realm.users[r.PathValue("id")] = user
		w.WriteHeader(http.StatusNoContent)
	}))
	mux.HandleFunc("GET /admin/realms/{realm}/organizations/{org}", admin(func(w http.ResponseWriter, r *http.Request) {
		if !realm.orgs[r.PathValue("org")] {
			// Keycloak 26.8 names this one in errorMessage.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errorMessage":"Organization not found."}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"` + r.PathValue("org") + `"}`))
	}))
	mux.HandleFunc("POST /admin/realms/{realm}/organizations/{org}/members", admin(func(w http.ResponseWriter, r *http.Request) {
		if realm.failMembers != 0 {
			w.WriteHeader(realm.failMembers)
			return
		}
		var id string
		body, _ := io.ReadAll(r.Body)
		if json.Unmarshal(body, &id) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		realm.members[r.PathValue("org")] = append(realm.members[r.PathValue("org")], id)
		w.WriteHeader(http.StatusCreated)
	}))
	realm.Server = httptest.NewServer(mux)
	t.Cleanup(realm.Close)
	return realm
}

func (f *fakeRealm) admin(secret string) *realmAdmin {
	return f.adminOf("pocketbook", secret)
}

// adminOf is the client of the admin API of the realm named.
func (f *fakeRealm) adminOf(realmName, secret string) *realmAdmin {
	cfg := testConfig("")
	cfg.KeycloakAdminURL = f.URL + "/admin/realms/" + realmName
	cfg.KeycloakTokenURL = f.URL + "/token"
	cfg.KeycloakAdminClient = "pocketbook-bff-admin"
	cfg.KeycloakAdminSecret = secret
	cfg.KeycloakSigninClient = "pocketbook-bff-signin"
	cfg.KeycloakSigninSecret = signinTestSecret
	cfg.KeycloakStaffSecret = staffTestSecret
	cfg.KeycloakLogoutURL = f.URL + "/logout"
	return newRealmAdmin(cfg)
}

// idOf is the id of the user with the user name, empty without one.
func (f *fakeRealm) idOf(username string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.idOfLocked(username)
}

// idOfLocked is idOf for a caller that holds the lock.
func (f *fakeRealm) idOfLocked(username string) string {
	for id, user := range f.users {
		if user.username == username {
			return id
		}
	}
	return ""
}

// createLogin makes the login of a player as a first sign-up does: no id
// known, and the id made not recorded.
func createLogin(ctx context.Context, admin *realmAdmin, playerID, password, brandID string) error {
	_, err := admin.makeLogin(ctx, playerID, password, brandID, "", func(context.Context, string) error { return nil })
	return err
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// PR-100303: the login of a player keeps nothing personal. Its
// representation names the player_id as the user name, the password, the
// group of players and nothing else — no email, no name, no attribute — and
// the user becomes a member of its brand. The player then signs in by its
// player_id; a wrong password and an unknown login are the same refusal.
func TestRealmAdminMakesALoginWithoutPersonalData(t *testing.T) {
	ctx := testContext(t)
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player, brand := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, player, "the password", brand); err != nil {
		t.Fatalf("create: %v", err)
	}
	if len(realm.made) != 1 {
		t.Fatalf("the realm made %d users, want 1", len(realm.made))
	}
	made := realm.made[0]
	keys := make([]string, 0, len(made))
	for key := range made {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"credentials", "enabled", "groups", "username"}) || made["username"] != player {
		t.Fatalf("the user is %v, want the player_id as its user name with its password and group, and nothing else", made)
	}
	if members := realm.members[brand]; len(members) != 1 || members[0] != realm.idOf(player) {
		t.Fatalf("the members of the brand are %v, want the user of the player", members)
	}

	token, err := admin.signIn(ctx, player, "the password")
	if err != nil || token.AccessToken != "token-of-"+player || token.TokenType != "Bearer" {
		t.Fatalf("signIn = %+v, %v, want the token of the player", token, err)
	}
	for _, wrong := range []struct{ user, password string }{{player, "another password"}, {uuid.Must(uuid.NewV7()).String(), "the password"}} {
		if _, err := admin.signIn(ctx, wrong.user, wrong.password); !errors.Is(err, errWrongCredentials) {
			t.Errorf("signIn(%s) = %v, want errWrongCredentials", wrong.user, err)
		}
	}
}

// The user of an erased player is found by its user name and removed; a
// user removed before is no error, so a repeat of DELETE /me ends in 204. A
// realm that refuses is an error that names neither the secret nor the
// token.
func TestRealmAdminRemovesTheUser(t *testing.T) {
	ctx := testContext(t)
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, player, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	if err := admin.remove(ctx, player); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if realm.idOf(player) != "" {
		t.Fatal("the user is still in the realm")
	}
	if err := admin.remove(ctx, player); err != nil {
		t.Fatalf("remove of a user removed before: %v", err)
	}

	other := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, admin, other, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	realm.failDelete = http.StatusInternalServerError
	if err := admin.remove(ctx, other); err == nil || !strings.Contains(err.Error(), "status 500") {
		t.Fatalf("remove from a failing realm = %v, want the status", err)
	}
	wrong := realm.admin("another-secret-of-the-test")
	defer wrong.close()
	err := wrong.remove(ctx, other)
	if err == nil || strings.Contains(err.Error(), "another-secret") || strings.Contains(err.Error(), "admin-token") {
		t.Fatalf("remove with a wrong secret = %v, want an error without the secret", err)
	}
}

// T-0015, round 2: a user the realm does not have is a user removed before
// only when the realm says so. A realm that is not there — a wrong
// BFF_KEYCLOAK_ADMIN_URL — is a failure, and DELETE /me answers 503 instead
// of 204 with the user left in Keycloak.
func TestRealmAdminTellsAMissingRealmFromAMissingUser(t *testing.T) {
	ctx := testContext(t)
	realm := newFakeRealm(t)
	right := realm.admin(realmTestSecret)
	defer right.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(ctx, right, player, "the password", uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatal(err)
	}
	wrongRealm := realm.adminOf("pocketbok", realmTestSecret)
	defer wrongRealm.close()
	err := wrongRealm.remove(ctx, player)
	if err == nil || !strings.Contains(err.Error(), "Realm not found") {
		t.Fatalf("remove through a realm that is not there = %v, want the 404 of the realm as a failure", err)
	}
	if realm.idOf(player) == "" {
		t.Fatal("the user is gone")
	}
	if err := right.remove(ctx, uuid.Must(uuid.NewV7()).String()); err != nil {
		t.Fatalf("remove of a user that is not there = %v, want success", err)
	}
}

// PR-100308, review #6: only invalid_grant is a wrong password. A realm that
// refuses the client of BFF, invalid_client for a wrong secret, is
// errClientRefused and never errWrongCredentials, so that BFF answers it 503
// and logs it instead of telling the player its password is wrong.
func TestRealmAdminTellsAWrongClientFromAWrongPassword(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.signIn(testContext(t), player, "another password"); !errors.Is(err, errWrongCredentials) || errors.Is(err, errClientRefused) {
		t.Fatalf("a wrong password: %v, want errWrongCredentials", err)
	}
	admin.signinSecret = "a wrong secret"
	for name, grant := range map[string]func() error{
		"sign-in": func() error { _, err := admin.signIn(testContext(t), player, "the password"); return err },
		"refresh": func() error { _, err := admin.refresh(testContext(t), "refresh-of-"+player); return err },
	} {
		if err := grant(); !errors.Is(err, errClientRefused) || errors.Is(err, errWrongCredentials) {
			t.Fatalf("a %s with a wrong secret of the client: %v, want errClientRefused", name, err)
		}
	}
}

// PR-100308: the sign-in gives a short access token and a long refresh
// token, and the refresh token renews both. A refresh token the realm does
// not take is errWrongCredentials.
func TestRealmAdminRenewsTheTokens(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	first, err := admin.signIn(testContext(t), player, "the password")
	if err != nil || first.RefreshToken == "" || first.RefreshExpiresIn == 0 {
		t.Fatalf("signIn = %+v, %v; want a refresh token with its lifetime", first, err)
	}
	renewed, err := admin.refresh(testContext(t), first.RefreshToken)
	if err != nil || renewed.AccessToken != "renewed-of-"+player || renewed.RefreshToken == "" {
		t.Fatalf("refresh = %+v, %v; want new tokens of the player", renewed, err)
	}
	if _, err := admin.refresh(testContext(t), "not a refresh token"); !errors.Is(err, errWrongCredentials) {
		t.Fatalf("refresh of a token the realm does not take: %v, want errWrongCredentials", err)
	}
}

// PR-100308: a repeat of a sign-up whose login was made, and whose
// registration did not finish, finds the login there already. The login
// takes the password of the repeat and stays one user, a member of its
// brand.
func TestRealmAdminTakesTheLoginOfAnUnfinishedSignUp(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the first password", brandA); err != nil {
		t.Fatal(err)
	}
	if err := createLogin(testContext(t), admin, player, "the password of the repeat", brandA); err != nil {
		t.Fatalf("create of a login made before: %v", err)
	}
	if _, err := admin.signIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
	if _, err := admin.signIn(testContext(t), player, "the first password"); !errors.Is(err, errWrongCredentials) {
		t.Fatalf("a sign-in with the first password: %v, want errWrongCredentials", err)
	}
	realm.mu.Lock()
	defer realm.mu.Unlock()
	if len(realm.users) != 1 {
		t.Fatalf("the realm has %d users, want one login", len(realm.users))
	}
}

// Round 4 of T-0015: a login that cannot be made a member of its brand
// stays. create answers the error, the realm removes nothing, and the repeat
// of the sign-up makes the same login a member and signs it in.
func TestRealmAdminKeepsALoginOutsideItsBrand(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	realm.mu.Lock()
	realm.failMembers = http.StatusInternalServerError
	realm.mu.Unlock()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err == nil {
		t.Fatal("create with a membership that fails = nil, want an error")
	}
	id := realm.idOf(player)
	realm.mu.Lock()
	deletes := len(realm.deletes)
	realm.failMembers = 0
	realm.mu.Unlock()
	if id == "" || deletes != 0 {
		t.Fatalf("after a membership that failed the login is %q and the realm got %d deletes, want the login kept", id, deletes)
	}
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatalf("the repeat of the sign-up: %v", err)
	}
	if _, err := admin.signIn(testContext(t), player, "the password"); err != nil {
		t.Fatalf("a sign-in after the repeat: %v", err)
	}
	realm.mu.Lock()
	defer realm.mu.Unlock()
	if realm.idOfLocked(player) != id || !slices.Contains(realm.members[brandA], id) {
		t.Fatalf("after the repeat the login is %q and the brand has %v, want the same login %s a member", realm.idOfLocked(player), realm.members[brandA], id)
	}
}

// Round 4 of T-0015 (review): two repeats of one sign-up run at once and get
// the same player. One makes the login and its membership and finishes the
// registration; the other finds the login made, sets its password and fails
// at the membership. The login the first one finished with must stay a
// member of its brand and sign in: removing it would leave a finished player
// without a login, refused at the sign-in and at the sign-up for good.
func TestAFailedRepeatKeepsTheLoginAnotherFinished(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	id := realm.idOf(player)
	realm.mu.Lock()
	realm.failMembers = http.StatusInternalServerError
	realm.mu.Unlock()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err == nil {
		t.Fatal("the repeat whose membership fails = nil, want an error")
	}
	if _, err := admin.signIn(testContext(t), player, "the password"); err != nil {
		t.Fatalf("the login the first sign-up finished with does not sign in after the failed repeat: %v", err)
	}
	realm.mu.Lock()
	defer realm.mu.Unlock()
	if realm.idOfLocked(player) != id || len(realm.deletes) != 0 || !slices.Contains(realm.members[brandA], id) {
		t.Fatalf("after the failed repeat the login is %q, the realm got %d deletes and the brand has %v; want %s kept, a member", realm.idOfLocked(player), len(realm.deletes), realm.members[brandA], id)
	}
}

// PR-100308, review #7: the organization of the brand is read before the
// sign-up writes anything. A 404 that names the organization is no brand; a
// 404 of a realm that is not there is a failure.
func TestRealmAdminTellsAMissingBrand(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	if exists, err := admin.brandExists(testContext(t), brandA); err != nil || !exists {
		t.Fatalf("brandExists of a brand of the realm = %v, %v; want true", exists, err)
	}
	if exists, err := admin.brandExists(testContext(t), uuid.Must(uuid.NewV7()).String()); err != nil || exists {
		t.Fatalf("brandExists of a brand the realm does not have = %v, %v; want false", exists, err)
	}
	other := realm.adminOf("another", realmTestSecret)
	defer other.close()
	if _, err := other.brandExists(testContext(t), brandA); err == nil {
		t.Fatal("brandExists in a realm that is not there = nil error, want a failure")
	}
}

// counts are the searches and the users the fake realm made so far.
func (f *fakeRealm) counts() (searches, creations int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.searches, f.creations
}

// Round 4 of T-0015 (the owner's option i): a login whose id player-service
// recorded is reached by that id. The repeat of a sign-up sets its password
// and the erasure removes it with no search of the realm, which the
// fine-grained permissions make slow, and no second user.
func TestAStoredLoginIDIsUsedWithNoSearch(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	var recorded string
	if _, err := admin.makeLogin(testContext(t), player, "the first password", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil }); err != nil {
		t.Fatal(err)
	}
	if recorded == "" || recorded != realm.idOf(player) {
		t.Fatalf("the id recorded is %q, want the id of the user made, %q", recorded, realm.idOf(player))
	}
	searchesBefore, creationsBefore := realm.counts()
	searched, err := admin.makeLogin(testContext(t), player, "the password of the repeat", brandA, recorded, func(context.Context, string) error {
		t.Fatal("a known login was recorded again")
		return nil
	})
	if err != nil || searched {
		t.Fatalf("the repeat with the stored id: searched %v, %v; want no search", searched, err)
	}
	if _, err := admin.signIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
	if err := admin.removeLogin(testContext(t), recorded); err != nil {
		t.Fatal(err)
	}
	searches, creations := realm.counts()
	if searches != searchesBefore || creations != creationsBefore || realm.idOf(player) != "" {
		t.Fatalf("with the stored id the realm got %d searches and %d users more and still has %q, want none, none and the login gone",
			searches-searchesBefore, creations-creationsBefore, realm.idOf(player))
	}
}

// The fallback: a login made by a sign-up that failed before its id was
// recorded is found by a search of its user name, reported as searched, and
// its id is recorded then.
func TestALoginWithNoStoredIDIsFoundBySearch(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the first password", brandA); err != nil {
		t.Fatal(err)
	}
	var recorded string
	searched, err := admin.makeLogin(testContext(t), player, "the password of the repeat", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil })
	if err != nil || !searched || recorded != realm.idOf(player) {
		t.Fatalf("a repeat with no stored id: searched %v, recorded %q, %v; want the login found by a search and its id %q recorded", searched, recorded, err, realm.idOf(player))
	}
	if _, err := admin.signIn(testContext(t), player, "the password of the repeat"); err != nil {
		t.Fatalf("a sign-in with the password of the repeat: %v", err)
	}
}

// A retry after the id was stored and the membership failed: the first
// sign-up made the login, recorded its id and failed at the membership; the
// repeat reaches the login by the stored id, makes it a member and makes no
// user and no search.
func TestARetryAfterAFailedMembershipUsesTheStoredID(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	realm.mu.Lock()
	realm.failMembers = http.StatusInternalServerError
	realm.mu.Unlock()
	var recorded string
	if _, err := admin.makeLogin(testContext(t), player, "the password", brandA, "", func(_ context.Context, id string) error { recorded = id; return nil }); err == nil {
		t.Fatal("a sign-up whose membership fails = nil, want an error")
	}
	if recorded == "" {
		t.Fatal("the id of the login was not recorded before the membership")
	}
	realm.mu.Lock()
	realm.failMembers = 0
	realm.mu.Unlock()
	searchesBefore, creationsBefore := realm.counts()
	recordedAgain := false
	if _, err := admin.makeLogin(testContext(t), player, "the password", brandA, recorded, func(context.Context, string) error { recordedAgain = true; return nil }); err != nil || recordedAgain {
		t.Fatalf("the repeat: recorded a login again %v, %v; want the stored one used", recordedAgain, err)
	}
	searches, creations := realm.counts()
	realm.mu.Lock()
	member := slices.Contains(realm.members[brandA], recorded)
	realm.mu.Unlock()
	if searches != searchesBefore || creations != creationsBefore || !member {
		t.Fatalf("the repeat made %d searches and %d users, and the login is a member: %v; want none, none and a member", searches-searchesBefore, creations-creationsBefore, member)
	}
}

// A stored id whose login the realm no longer has, removed by hand, is a
// login to make anew; its new id is recorded.
func TestAStoredIDTheRealmLostIsMadeAnew(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	var recorded string
	searched, err := admin.makeLogin(testContext(t), player, "the password", brandA, uuid.Must(uuid.NewV7()).String(), func(_ context.Context, id string) error { recorded = id; return nil })
	if err != nil || searched || recorded == "" || recorded != realm.idOf(player) {
		t.Fatalf("a lost login: searched %v, recorded %q, %v; want a new login %q recorded with no search", searched, recorded, err, realm.idOf(player))
	}
}

// Review #5 of T-0015: a link that cannot be recorded stops the sign-up
// before the membership. The user stays, unlinked, for the repeat to find
// by a search; a member that player-service cannot link would be a login a
// repeat might not reach by its id.
func TestAFailedRecordStopsBeforeTheMembership(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	unavailable := errors.New("player-service is unavailable")
	_, err := admin.makeLogin(testContext(t), player, "the password", brandA, "", func(context.Context, string) error { return unavailable })
	if !errors.Is(err, unavailable) {
		t.Fatalf("a sign-up whose link is not recorded = %v, want the error of the record", err)
	}
	realm.mu.Lock()
	members := slices.Clone(realm.members[brandA])
	realm.mu.Unlock()
	if len(members) != 0 {
		t.Fatalf("the brand has the members %v, want none: the membership comes after the link", members)
	}
}

// MEC-WEB: DELETE /session ends the session of its refresh token in the
// realm, and the token is refused from then on; a session that is over
// already is ended. The refresh and the logout go through the client that
// issued the token, which its azp names: the client of the staff for a
// token of the staff, the client of the sign-in for any other.
func TestRealmAdminEndsASessionThroughItsClient(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	player := uuid.Must(uuid.NewV7()).String()
	if err := createLogin(testContext(t), admin, player, "the password", brandA); err != nil {
		t.Fatal(err)
	}
	signed, err := admin.signIn(testContext(t), player, "the password")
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
			if _, err := admin.refresh(testContext(t), tt.token); err != nil {
				t.Fatalf("refresh before the logout: %v, want new tokens through %s", err, tt.client)
			}
			if err := admin.logout(testContext(t), tt.token); err != nil {
				t.Fatalf("logout: %v", err)
			}
			realm.mu.Lock()
			through := realm.ended[tt.token]
			realm.mu.Unlock()
			if through != tt.client {
				t.Errorf("the session was ended through %q, want %s", through, tt.client)
			}
			if _, err := admin.refresh(testContext(t), tt.token); !errors.Is(err, errWrongCredentials) {
				t.Errorf("refresh after the logout: %v, want errWrongCredentials", err)
			}
			if err := admin.logout(testContext(t), tt.token); err != nil {
				t.Errorf("a second logout: %v, want nil: the session is over", err)
			}
		})
	}
	admin.staffSecret = "a wrong secret"
	if err := admin.logout(testContext(t), staffRefreshToken); !errors.Is(err, errClientRefused) {
		t.Errorf("a logout with a wrong secret of the client: %v, want errClientRefused", err)
	}
}

// MEC-WEB: the code of a sign-in of the staff is traded through the client
// of the staff, with its secret, the verifier of the sign-in and the address
// of the callback, for the tokens and the ID token. A code with another
// verifier, or used twice, is errWrongCredentials.
func TestRealmAdminTradesTheCodeOfTheStaff(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	realm.mu.Lock()
	realm.codes["the-code"] = "the-verifier"
	realm.codes["another-code"] = "the-verifier"
	realm.mu.Unlock()
	tokens, idToken, err := admin.exchangeCode(testContext(t), "the-code", "the-verifier")
	if err != nil || tokens.AccessToken != "token-of-the-staff" || tokens.RefreshToken != staffRefreshToken || idToken != "id-of-the-staff" {
		t.Fatalf("exchangeCode = %+v, %q, %v; want the tokens and the ID token of the staff", tokens, idToken, err)
	}
	if _, _, err := admin.exchangeCode(testContext(t), "the-code", "the-verifier"); !errors.Is(err, errWrongCredentials) {
		t.Errorf("the same code again: %v, want errWrongCredentials", err)
	}
	if _, _, err := admin.exchangeCode(testContext(t), "another-code", "another-verifier"); !errors.Is(err, errWrongCredentials) {
		t.Errorf("a code with another verifier: %v, want errWrongCredentials", err)
	}
}

// MEC-WEB, DEC-100177: a refresh token goes back to the realm through the
// client its azp names when that is the client of the staff, and through the
// client of the sign-in of the players otherwise: a token of a player, of
// another client, without azp, or no JWT at all, which the realm then
// refuses itself. Only the claim decides, read from a JWT of three parts.
func TestTheClientOfARefreshTokenIsTheOneItsAzpNames(t *testing.T) {
	admin := newFakeRealm(t).admin(realmTestSecret)
	defer admin.close()
	jwt := func(payload string) string {
		return "eyJhbGciOiJIUzUxMiJ9." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".c2lnbmF0dXJl"
	}
	const signin = "pocketbook-bff-signin"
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
// session all the same: exchangeCode says errNoIDToken and gives the tokens,
// so that the callback ends that session.
func TestRealmAdminGivesTheTokensOfACodeWithoutAnIDToken(t *testing.T) {
	realm := newFakeRealm(t)
	admin := realm.admin(realmTestSecret)
	defer admin.close()
	realm.mu.Lock()
	realm.codes[codeWithoutIDToken] = "the-verifier"
	realm.mu.Unlock()
	tokens, idToken, err := admin.exchangeCode(testContext(t), codeWithoutIDToken, "the-verifier")
	if !errors.Is(err, errNoIDToken) || idToken != "" || tokens.RefreshToken != staffRefreshToken {
		t.Fatalf("exchangeCode = %+v, %q, %v; want errNoIDToken with the refresh token of the session", tokens, idToken, err)
	}
}
