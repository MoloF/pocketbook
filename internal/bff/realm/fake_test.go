package realm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The brands of the tests' realm, as the stand's realm has them, and the
// staff's client.
const (
	brandA      = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	brandB      = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	staffClient = "pocketbook-bff-staff"
	signin      = "pocketbook-bff-signin"
)

// codeWithoutIDToken is a code the fake realm trades without an ID token,
// as a realm whose staff client does not ask for openid does.
const codeWithoutIDToken = "code-without-an-id-token"

const (
	realmTestSecret  = "realm-secret-of-the-test"
	signinTestSecret = "signin-secret-of-the-test"
	staffTestSecret  = "staff-secret-of-the-test"
)

// staffRefreshToken is a refresh token the realm issued through the staff
// client, as Keycloak writes one: a JWT whose azp names the client. The fake
// realm reads only that claim of it.
var staffRefreshToken = "eyJhbGciOiJIUzUxMiJ9." + base64.RawURLEncoding.EncodeToString([]byte(`{"azp":"pocketbook-bff-staff","typ":"Refresh"}`)) + ".c2lnbmF0dXJl"

// fakeRealm is the realm as BFF uses it: a token for its service account's
// client credentials and for a user's password through its sign-in client,
// the users it makes, finds and deletes, and its organizations' members. A
// realm other than pocketbook is not there.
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
	orgs       map[string]bool
	// failMembers answers every membership with this status when it is set.
	failMembers int
	// searches and creations count the searches of users by name and the
	// users made.
	searches, creations int
	// ended are the refresh tokens whose sessions the logout ended, by the
	// client the logout came through.
	ended map[string]string
	// codes are the staff's sign-in codes, each with its verifier.
	codes map[string]string
}

type fakeUser struct {
	username, password string
}

func newFakeRealm(t *testing.T) *fakeRealm {
	t.Helper()
	f := &fakeRealm{users: map[string]fakeUser{}, members: map[string][]string{}, orgs: map[string]bool{brandA: true, brandB: true}, ended: map[string]string{}, codes: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", f.token)
	mux.HandleFunc("POST /logout", f.logout)
	mux.HandleFunc("POST /admin/realms/{realm}/users", f.admin(f.createUser))
	mux.HandleFunc("GET /admin/realms/{realm}/users", f.admin(f.findUsers))
	mux.HandleFunc("DELETE /admin/realms/{realm}/users/{id}", f.admin(f.deleteUser))
	mux.HandleFunc("PUT /admin/realms/{realm}/users/{id}/reset-password", f.admin(f.resetPassword))
	mux.HandleFunc("GET /admin/realms/{realm}/organizations/{org}", f.admin(f.organization))
	mux.HandleFunc("POST /admin/realms/{realm}/organizations/{org}/members", f.admin(f.addMember))
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

func notFound(w http.ResponseWriter, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error":"` + message + `"}`))
}

func refuse(w http.ResponseWriter, status int, body string) {
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

// admin serves an admin API call of the service account's token, in the
// realm pocketbook, under the fake's lock.
func (f *fakeRealm) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer admin-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.PathValue("realm") != "pocketbook" {
			notFound(w, "Realm not found.")
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		next(w, r)
	}
}

// token serves the token endpoint: a grant of a BFF client.
func (f *fakeRealm) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	form := r.PostForm
	w.Header().Set("Content-Type", "application/json")
	client, grant := form.Get("client_id"), form.Get("grant_type")
	switch {
	case grant == "client_credentials" && client == "pocketbook-bff-admin" && form.Get("client_secret") == realmTestSecret:
		_, _ = w.Write([]byte(`{"access_token":"admin-token","expires_in":60}`))
	case client == signin && form.Get("client_secret") != signinTestSecret,
		client == staffClient && form.Get("client_secret") != staffTestSecret:
		refuse(w, http.StatusUnauthorized, `{"error":"invalid_client","error_description":"Invalid client or Invalid client credentials"}`)
	case grant == "password" && client == signin:
		f.passwordGrant(w, form)
	case grant == "authorization_code" && client == staffClient:
		f.codeGrant(w, form)
	case grant == "refresh_token" && client == staffClient:
		f.staffRefreshGrant(w, form)
	case grant == "refresh_token" && client == signin:
		f.playerRefreshGrant(w, form)
	default:
		w.WriteHeader(http.StatusUnauthorized)
	}
}

func (f *fakeRealm) passwordGrant(w http.ResponseWriter, form url.Values) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, user := range f.users {
		if user.username == form.Get("username") && user.password == form.Get("password") {
			_, _ = w.Write([]byte(`{"access_token":"token-of-` + user.username + `","token_type":"Bearer","expires_in":300,"refresh_token":"refresh-of-` +
				user.username + `","refresh_expires_in":2592000}`))
			return
		}
	}
	refuse(w, http.StatusUnauthorized, `{"error":"invalid_grant","error_description":"Invalid user credentials"}`)
}

func (f *fakeRealm) codeGrant(w http.ResponseWriter, form url.Values) {
	f.mu.Lock()
	defer f.mu.Unlock()
	verifier, found := f.codes[form.Get("code")]
	delete(f.codes, form.Get("code"))
	if !found || verifier != form.Get("code_verifier") || form.Get("redirect_uri") != "http://bo.localhost:8000/api/staff/callback" {
		refuse(w, http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Code not valid"}`)
		return
	}
	if form.Get("code") == codeWithoutIDToken {
		_, _ = w.Write([]byte(`{"access_token":"token-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` + staffRefreshToken + `","refresh_expires_in":1800}`))
		return
	}
	_, _ = w.Write([]byte(`{"access_token":"token-of-the-staff","id_token":"id-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` +
		staffRefreshToken + `","refresh_expires_in":1800}`))
}

func (f *fakeRealm) staffRefreshGrant(w http.ResponseWriter, form url.Values) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if form.Get("refresh_token") != staffRefreshToken || f.ended[staffRefreshToken] != "" {
		refuse(w, http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Invalid refresh token. Token client and authorized client don't match"}`)
		return
	}
	_, _ = w.Write([]byte(`{"access_token":"renewed-of-the-staff","token_type":"Bearer","expires_in":300,"refresh_token":"` + staffRefreshToken + `","refresh_expires_in":1800}`))
}

func (f *fakeRealm) playerRefreshGrant(w http.ResponseWriter, form url.Values) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ended[form.Get("refresh_token")] != "" || strings.Contains(form.Get("refresh_token"), ".") {
		refuse(w, http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Invalid refresh token"}`)
		return
	}
	username, _ := strings.CutPrefix(form.Get("refresh_token"), "refresh-of-")
	for _, user := range f.users {
		if user.username == username {
			_, _ = w.Write([]byte(`{"access_token":"renewed-of-` + username + `","token_type":"Bearer","expires_in":300,"refresh_token":"refresh-of-` +
				username + `","refresh_expires_in":2592000}`))
			return
		}
	}
	refuse(w, http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Invalid refresh token"}`)
}

// logout ends a refresh token's session through the client that issued it,
// and refuses a token it does not take.
func (f *fakeRealm) logout(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	form := r.PostForm
	secrets := map[string]string{signin: signinTestSecret, staffClient: staffTestSecret}
	if want, known := secrets[form.Get("client_id")]; !known || form.Get("client_secret") != want {
		refuse(w, http.StatusUnauthorized, `{"error":"invalid_client"}`)
		return
	}
	token := form.Get("refresh_token")
	f.mu.Lock()
	defer f.mu.Unlock()
	staffToken := token == staffRefreshToken
	if f.ended[token] != "" || staffToken != (form.Get("client_id") == staffClient) {
		refuse(w, http.StatusBadRequest, `{"error":"invalid_grant","error_description":"Invalid refresh token"}`)
		return
	}
	f.ended[token] = form.Get("client_id")
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeRealm) createUser(w http.ResponseWriter, r *http.Request) {
	var rep map[string]any
	body, _ := io.ReadAll(r.Body)
	if json.Unmarshal(body, &rep) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.made = append(f.made, rep)
	f.creations++
	for _, user := range f.users {
		if user.username == rep["username"] {
			refuse(w, http.StatusConflict, `{"errorMessage":"User exists with same username"}`)
			return
		}
	}
	id := uuid.Must(uuid.NewV7()).String()
	password := ""
	if credentials, _ := rep["credentials"].([]any); len(credentials) == 1 {
		password, _ = credentials[0].(map[string]any)["value"].(string)
	}
	username, _ := rep["username"].(string)
	f.users[id] = fakeUser{username: username, password: password}
	w.Header().Set("Location", f.URL+"/admin/realms/pocketbook/users/"+id)
	w.WriteHeader(http.StatusCreated)
}

func (f *fakeRealm) findUsers(w http.ResponseWriter, r *http.Request) {
	f.searches++
	found := []map[string]string{}
	for id, user := range f.users {
		if user.username == r.URL.Query().Get("username") {
			found = append(found, map[string]string{"id": id, "username": user.username})
		}
	}
	_ = json.NewEncoder(w).Encode(found)
}

func (f *fakeRealm) deleteUser(w http.ResponseWriter, r *http.Request) {
	if f.failDelete != 0 {
		w.WriteHeader(f.failDelete)
		return
	}
	id := r.PathValue("id")
	f.deletes = append(f.deletes, id)
	if _, found := f.users[id]; !found {
		notFound(w, "User not found")
		return
	}
	delete(f.users, id)
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeRealm) resetPassword(w http.ResponseWriter, r *http.Request) {
	user, found := f.users[r.PathValue("id")]
	var credential struct {
		Value string `json:"value"`
	}
	body, _ := io.ReadAll(r.Body)
	if !found || json.Unmarshal(body, &credential) != nil {
		notFound(w, "User not found")
		return
	}
	user.password = credential.Value
	f.users[r.PathValue("id")] = user
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeRealm) organization(w http.ResponseWriter, r *http.Request) {
	if !f.orgs[r.PathValue("org")] {
		// Keycloak 26.8 names this one in errorMessage.
		w.Header().Set("Content-Type", "application/json")
		refuse(w, http.StatusNotFound, `{"errorMessage":"Organization not found."}`)
		return
	}
	_, _ = w.Write([]byte(`{"id":"` + r.PathValue("org") + `"}`))
}

func (f *fakeRealm) addMember(w http.ResponseWriter, r *http.Request) {
	if f.failMembers != 0 {
		w.WriteHeader(f.failMembers)
		return
	}
	var id string
	body, _ := io.ReadAll(r.Body)
	if json.Unmarshal(body, &id) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.members[r.PathValue("org")] = append(f.members[r.PathValue("org")], id)
	w.WriteHeader(http.StatusCreated)
}

// client is BFF's client of the fake realm, its service account's secret
// given.
func (f *fakeRealm) client(secret string) *Client {
	return f.clientOf("pocketbook", secret)
}

// clientOf is BFF's client of the realm named.
func (f *fakeRealm) clientOf(realmName, secret string) *Client {
	cfg := testConfig()
	cfg.AdminURL = f.URL + "/admin/realms/" + realmName
	cfg.TokenURL = f.URL + "/token"
	cfg.AdminSecret = secret
	cfg.LogoutURL = f.URL + "/logout"
	return New(cfg)
}

// testConfig is BFF's clients of the tests' realm, which nothing serves
// until a test names its endpoints.
func testConfig() Config {
	return Config{
		AdminURL: "http://127.0.0.1:1/admin/realms/pocketbook", TokenURL: "http://127.0.0.1:1/token", LogoutURL: "http://127.0.0.1:1/logout",
		AdminClient: "pocketbook-bff-admin", AdminSecret: realmTestSecret,
		SigninClient: signin, SigninSecret: signinTestSecret,
		StaffClient: staffClient, StaffSecret: staffTestSecret, StaffRedirect: "http://bo.localhost:8000/api/staff/callback",
		Timeout: 750 * time.Millisecond,
	}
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

// counts are the searches and the users the fake realm made so far.
func (f *fakeRealm) counts() (searches, creations int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.searches, f.creations
}

// createLogin makes a player's login as a first sign-up does: no id known,
// and the id made not recorded.
func createLogin(ctx context.Context, c *Client, playerID, password, brandID string) error {
	_, err := c.MakeLogin(ctx, playerID, password, brandID, "", func(context.Context, string) error { return nil })
	return err
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}
