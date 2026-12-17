package load

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// fakeStand is BFF and Keycloak as the harness meets them in a run, on one
// server: POST /signup, /signin, /token/refresh and /me/kyc of BFF, and the
// token endpoint and the admin API of the realm. It notes what came.
type fakeStand struct {
	*httptest.Server
	mu sync.Mutex
	// keys are the Idempotency-Keys of the sign-ups, passwords their
	// passwords, by email; players the player_ids by email.
	keys      []string
	passwords map[string]string
	players   map[string]string
	// grants are the clients the token endpoint was asked by, with the
	// grant: "pocketbook-dev password", for one.
	grants []string
	// refreshes are the refresh tokens POST /token/refresh renewed;
	// refuseRefresh makes it answer 401. refreshTries counts every call of
	// the route, refused or not: a renewal that must not be sent at all is
	// seen there.
	refreshes     []string
	refuseRefresh bool
	refreshTries  int
	// erased are the refresh tokens of players whose login BFF has removed
	// from the realm: POST /token/refresh answers them 401, as the realm
	// refuses a token of a login that is gone.
	erased  map[string]bool
	signIns int
}

const fakeSigninSecret = "the secret of the client of BFF"

// fakeJWT is an access token whose sub is the player.
func fakeJWT(sub string) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + sub + `"}`))
	return "e30." + payload + ".signature"
}

func newFakeStand(t *testing.T) *fakeStand {
	t.Helper()
	f := &fakeStand{passwords: map[string]string{}, players: map[string]string{}, erased: map[string]bool{}}
	tokens := func(sub string) map[string]any {
		return map[string]any{"access_token": fakeJWT(sub), "refresh_token": "refresh-of-" + sub, "expires_in": 300, "refresh_expires_in": 604800}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /signup", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
		id := uuid.Must(uuid.NewV7()).String()
		f.passwords[body["email"]], f.players[body["email"]] = body["password"], id
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"profile": map[string]any{
			"player_id": id, "full_name": body["full_name"], "email": body["email"], "currency": body["currency"], "limits": map[string]string{},
		}})
	})
	mux.HandleFunc("POST /signin", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.signIns++
		if want, found := f.passwords[body["email"]]; !found || want != body["password"] {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"UNAUTHENTICATED","message":"the email or the password is wrong"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(tokens(f.players[body["email"]]))
	})
	mux.HandleFunc("POST /token/refresh", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.refreshTries++
		if f.refuseRefresh || f.erased[body["refresh_token"]] {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.refreshes = append(f.refreshes, body["refresh_token"])
		_ = json.NewEncoder(w).Encode(tokens(strings.TrimPrefix(body["refresh_token"], "refresh-of-")))
	})
	mux.HandleFunc("POST /me/kyc", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"kyc_status":"KYC_STATUS_SUBMITTED"}`))
	})
	mux.HandleFunc("POST /realms/pocketbook/protocol/openid-connect/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		form := r.PostForm
		f.mu.Lock()
		f.grants = append(f.grants, form.Get("client_id")+" "+form.Get("grant_type"))
		f.mu.Unlock()
		if form.Get("client_id") == bffClient && form.Get("client_secret") != fakeSigninSecret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(tokens(form.Get("username")))
	})
	mux.HandleFunc("GET /admin/realms/pocketbook/users", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{{"id": "id-of-" + r.URL.Query().Get("username"), "username": r.URL.Query().Get("username")}})
	})
	created := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Location", "http://"+r.Host+r.URL.Path+"/"+uuid.Must(uuid.NewV7()).String())
		w.WriteHeader(http.StatusCreated)
	}
	mux.HandleFunc("POST /admin/realms/pocketbook/organizations", created)
	mux.HandleFunc("POST /admin/realms/pocketbook/users", created)
	mux.HandleFunc("POST /admin/realms/pocketbook/organizations/{org}/members", created)
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}
