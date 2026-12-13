package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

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

// PR-100308: every player of the run signs up through BFF with an
// Idempotency-Key of its own and a password of eight characters at least,
// the noisy player, the users of k6 and the probe among them, and signs in
// through BFF by its email: the realm keeps its tokens, which BFF renews, and
// the realm of the stand is never asked for the token of a player. k6 gets
// the email and the password of its users.
func TestEveryPlayerSignsUpAndInThroughBFF(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	m := newMeRun(stand.URL, stand.Client(), r, uuid.Must(uuid.NewV7()), "markertoken", "run-test", newBetTally(), 3)
	if err := m.signUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	stand.mu.Lock()
	defer stand.mu.Unlock()
	if len(stand.keys) != m.registered() || m.registered() != playerCount+eraserCount+3 {
		t.Fatalf("%d sign-ups for %d players, want one each", len(stand.keys), m.registered())
	}
	seen := map[string]bool{}
	for _, key := range stand.keys {
		if key == "" || seen[key] {
			t.Fatalf("a sign-up with the key %q, want a key of its own", key)
		}
		seen[key] = true
	}
	for email, password := range stand.passwords {
		if utf8.RuneCountInString(password) < 8 {
			t.Fatalf("the password of %s has %d characters, want 8 at least", email, utf8.RuneCountInString(password))
		}
	}
	for _, grant := range stand.grants {
		if grant != loadClient+" client_credentials" {
			t.Fatalf("the realm was asked for %q, want no token of a player from it, only those of the admin API", grant)
		}
	}
	for _, id := range append(m.playerIDs(), m.otherIDs()...) {
		r.mu.Lock()
		s := r.tokens[id]
		r.mu.Unlock()
		if s == nil || !s.throughBFF || s.email == "" || s.refresh == "" {
			t.Fatalf("the realm keeps %+v for the player %s, want its tokens of BFF with its email", s, id)
		}
	}
	pairs := strings.Split(catalogUsers(r, m.otherIDs()[1:3]), ",")
	for _, pair := range pairs {
		email, password, found := strings.Cut(pair, ":")
		if !found || stand.passwords[email] != password {
			t.Fatalf("k6 gets the pair %q, want the email and the password of a player", pair)
		}
	}
}

// PR-100308: the tokens of the players are renewed through POST
// /token/refresh of BFF, those of the staff through pocketbook-dev. A
// renewal through BFF that fails is an error of the run, under its route.
func TestTokensAreRenewedThroughTheirOwnRoute(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	tally := newBetTally()
	soon := tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-player", ExpiresIn: 30}
	r.keepPlayer("the-player", "ann@run.test", "a password", soon)
	r.mu.Lock()
	r.tokens["the-staff"] = &session{username: "the-staff", refresh: "refresh-of-the-staff", expires: time.Now().Add(30 * time.Second)}
	r.mu.Unlock()

	// Before BFF runs, only the staff are renewed.
	r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })
	stand.mu.Lock()
	if len(stand.refreshes) != 0 || len(stand.grants) != 1 || stand.grants[0] != staffClient+" refresh_token" {
		t.Fatalf("before BFF runs: BFF renewed %v and the realm got %v, want the staff alone through %s", stand.refreshes, stand.grants, staffClient)
	}
	stand.mu.Unlock()

	r.renewThrough(stand.URL, newBFFClient(), tally)
	r.mu.Lock()
	r.tokens["the-player"].expires = time.Now()
	r.mu.Unlock()
	r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })
	stand.mu.Lock()
	if len(stand.refreshes) != 1 || stand.refreshes[0] != "refresh-of-the-player" {
		t.Fatalf("BFF renewed %v, want the token of the player", stand.refreshes)
	}
	stand.refuseRefresh = true
	stand.mu.Unlock()
	if got := r.accessToken("the-player"); got != fakeJWT("the-player") {
		t.Fatalf("the access token after the renewal is %q, want the new one", got)
	}

	r.mu.Lock()
	r.tokens["the-player"].expires = time.Now()
	r.mu.Unlock()
	r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })
	tally.mu.Lock()
	defer tally.mu.Unlock()
	if tally.errors != 1 || !strings.Contains(tally.firstError, "POST /token/refresh") {
		t.Fatalf("a refused renewal: %d errors, the first %q; want one of POST /token/refresh", tally.errors, tally.firstError)
	}
}

// PR-100308: the harness signs the staff in through pocketbook-dev and the
// strangers, players who never register, through the client of BFF with
// its secret: pocketbook-dev denies a player.
func TestStrangersSignInThroughTheClientOfBFF(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	if _, err := r.open(context.Background(), "run-test", []userGroup{{count: 2, path: playersGroup}, {count: 1, path: supportsGroup}}); err != nil {
		t.Fatal(err)
	}
	stand.mu.Lock()
	defer stand.mu.Unlock()
	want := []string{loadClient + " client_credentials", bffClient + " password", bffClient + " password", staffClient + " password"}
	if strings.Join(stand.grants, ",") != strings.Join(want, ",") {
		t.Fatalf("the realm was asked %v, want %v", stand.grants, want)
	}
}

// PR-100308: a sign-in of the load that is refused is an error of the run,
// under POST /signin, and its time is measured.
func TestASignInOfTheLoadIsMeasuredAndJudged(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	tally := newBetTally()
	m := newMeRun(stand.URL, stand.Client(), r, uuid.Must(uuid.NewV7()), "markertoken", "run-test", tally, 0)
	if err := m.signUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	before := len(m.signInTimes)
	m.mu.Unlock()
	m.signInOne(context.Background())
	m.mu.Lock()
	measured := len(m.signInTimes) - before
	m.mu.Unlock()
	if measured != 1 || tally.errors != 0 {
		t.Fatalf("a sign-in of the load: %d measured, %d errors; want one measured and none", measured, tally.errors)
	}

	stand.mu.Lock()
	for email := range stand.passwords {
		stand.passwords[email] = "changed"
	}
	stand.mu.Unlock()
	m.signInOne(context.Background())
	if tally.errors != 1 || !strings.Contains(tally.firstError, "POST /signin") {
		t.Fatalf("a refused sign-in of the load: %d errors, the first %q; want one of POST /signin", tally.errors, tally.firstError)
	}
}
