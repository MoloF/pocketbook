package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// fakeBFFAnswering is a BFF that answers every request with the statuses
// given, one after the other, the last one again once they run out, and
// notes the Idempotency-Key of every request.
type fakeBFFAnswering struct {
	*httptest.Server
	mu       sync.Mutex
	statuses []int
	body     string
	keys     []string
}

func newFakeBFFAnswering(t *testing.T, body string, statuses ...int) *fakeBFFAnswering {
	t.Helper()
	f := &fakeBFFAnswering{statuses: statuses, body: body}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.keys = append(f.keys, r.Header.Get("Idempotency-Key"))
		status := f.statuses[0]
		if len(f.statuses) > 1 {
			f.statuses = f.statuses[1:]
		}
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status == http.StatusServiceUnavailable {
			_, _ = w.Write([]byte(`{"code":"ACCOUNT_NOT_REMOVED","message":"repeat the request"}`))
			return
		}
		_, _ = w.Write([]byte(f.body))
	}))
	t.Cleanup(f.Close)
	return f
}

func meRunOf(url string) *meRun {
	return newMeRun(url, http.DefaultClient, newRealm("http://keycloak.invalid", "", "", nil), uuid.Must(uuid.NewV7()), "token", "run", newBetTally(), 0)
}

// Round 4 of T-0015 (the soak of CI): a sign-up and an erasure that BFF
// answered 503 are repeated as a client repeats them, the sign-up with the
// same Idempotency-Key, and the run counts the repeats apart from its
// errors: only a last answer that fails is one.
func TestA503IsRepeatedWithTheSameKey(t *testing.T) {
	bff := newFakeBFFAnswering(t, `{}`, http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusCreated)
	m := meRunOf(bff.URL)
	m.pause = noPause
	status, _, err := m.sendRetried(context.Background(), http.MethodPost, "/signup", uuid.Nil, map[string]string{"email": "a@b.test"}, map[string]string{"Idempotency-Key": "the key"})
	if err != nil || status != http.StatusCreated {
		t.Fatalf("a sign-up answered 503 twice: last status %d, %v; want 201 on the third try", status, err)
	}
	bff.mu.Lock()
	keys := slices.Clone(bff.keys)
	bff.mu.Unlock()
	if !slices.Equal(keys, []string{"the key", "the key", "the key"}) {
		t.Fatalf("the tries sent the keys %q, want the same key three times", keys)
	}
	if got := m.retries["POST /signup"]; got != 2 {
		t.Fatalf("%d repeats of POST /signup counted, want 2", got)
	}
}

// The repeats stop at retryTries: a BFF that answers 503 every time gets
// retryTries requests, and the last 503 is the answer the run judges.
func TestTheRepeatsStop(t *testing.T) {
	bff := newFakeBFFAnswering(t, `{}`, http.StatusServiceUnavailable)
	m := meRunOf(bff.URL)
	m.pause = noPause
	status, answer, _ := m.sendRetried(context.Background(), http.MethodDelete, "/me", uuid.Must(uuid.NewV7()), nil, nil)
	bff.mu.Lock()
	tries := len(bff.keys)
	bff.mu.Unlock()
	if status != http.StatusServiceUnavailable || tries != retryTries || m.retries["DELETE /me"] != retryTries-1 {
		t.Fatalf("a BFF that always answers 503: last status %d after %d tries, %d repeats; want 503 after %d tries", status, tries, m.retries["DELETE /me"], retryTries)
	}
	if problemCode(answer) != accountNotRemoved {
		t.Fatalf("the last answer has the code %q, want %s", problemCode(answer), accountNotRemoved)
	}
}

// What the last answer of DELETE /me says of the player decides what the
// projection of wallet-service must hold: 204 and 503 ACCOUNT_NOT_REMOVED
// both erased it in player-service, whose tombstone the projection holds;
// any other answer erased nothing.
func TestTheLastAnswerOfAnErasureDecidesTheTombstone(t *testing.T) {
	m := meRunOf("http://bff.invalid")
	for _, tt := range []struct {
		name         string
		status       int
		body         string
		erased, done bool
	}{
		{"204", http.StatusNoContent, "", true, true},
		{"503 ACCOUNT_NOT_REMOVED", http.StatusServiceUnavailable, `{"code":"ACCOUNT_NOT_REMOVED"}`, true, false},
		{"503 of player-service", http.StatusServiceUnavailable, `{"code":"UNAVAILABLE"}`, false, false},
		{"401", http.StatusUnauthorized, `{"code":"UNAUTHENTICATED"}`, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &meState{version: 3}
			before := m.erased
			m.noteErasure(s, tt.status, []byte(tt.body))
			if s.erased != tt.erased || (s.version == 4) != tt.erased || (m.erased == before+1) != tt.done {
				t.Fatalf("after %s: erased %v at version %d, erasers done %d; want erased %v, one more done %v", tt.name, s.erased, s.version, m.erased-before, tt.erased, tt.done)
			}
		})
	}
}

// A client waits a quarter of a second before its first repeat, twice as
// long before every next one, and never more than four seconds.
func TestRetryPause(t *testing.T) {
	for _, tt := range []struct {
		repeat int
		want   time.Duration
	}{
		{1, 250 * time.Millisecond},
		{2, 500 * time.Millisecond},
		{3, time.Second},
		{4, 2 * time.Second},
		{5, 4 * time.Second},
		{6, 4 * time.Second},
		{40, 4 * time.Second},
	} {
		if got := retryPause(tt.repeat); got != tt.want {
			t.Errorf("retryPause(%d) = %s, want %s", tt.repeat, got, tt.want)
		}
	}
}

// noPause stands in for retryPause where a test needs no real wait.
func noPause(int) time.Duration { return 0 }

// Only a 503 is repeated, and the end of the run ends the repeats: a
// repeat that is never sent is not counted.
func TestWhileUnavailable(t *testing.T) {
	for _, tt := range []struct {
		name      string
		answers   []int
		cancelled bool
		wantSent  int
	}{
		{name: "200 at once", answers: []int{http.StatusOK}, wantSent: 1},
		{name: "401 at once", answers: []int{http.StatusUnauthorized}, wantSent: 1},
		{name: "a 503, then 200", answers: []int{http.StatusServiceUnavailable, http.StatusOK}, wantSent: 2},
		{name: "two 503, then 401", answers: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusUnauthorized}, wantSent: 3},
		{name: "a 503 at the end of the run", answers: []int{http.StatusServiceUnavailable, http.StatusOK}, cancelled: true, wantSent: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancelled {
				cancel()
			}
			sent, repeated := 0, 0
			whileUnavailable(ctx, noPause, func() bool {
				sent++
				return tt.answers[sent-1] == http.StatusServiceUnavailable
			}, func() { repeated++ })
			if sent != tt.wantSent || repeated != tt.wantSent-1 {
				t.Fatalf("%d sent and %d repeats counted, want %d sent and a repeat for each after the first", sent, repeated, tt.wantSent)
			}
		})
	}
}

// A sign-in by an email that BFF answers 503, because Keycloak did not
// answer it in time, is repeated as a client repeats it: a repeat that
// gets the tokens is no error, and the repeats are counted apart.
func TestASignInAnswered503IsRepeated(t *testing.T) {
	for _, tt := range []struct {
		name        string
		statuses    []int
		wantRepeats int
		wantErr     bool
	}{
		{name: "200", statuses: []int{http.StatusOK}},
		{name: "a 503, then 200", statuses: []int{http.StatusServiceUnavailable, http.StatusOK}, wantRepeats: 1},
		{name: "two 503, then 200", statuses: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK}, wantRepeats: 2},
		{name: "401", statuses: []int{http.StatusUnauthorized}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			player := uuid.Must(uuid.NewV7())
			tokens := `{"access_token":"` + fakeJWT(player.String()) + `","refresh_token":"r","expires_in":300,"refresh_expires_in":604800}`
			bff := newFakeBFFAnswering(t, tokens, tt.statuses...)
			m := meRunOf(bff.URL)
			m.pause = noPause
			err := m.signInByEmail(context.Background(), &meState{id: player, email: "ann@run.test"}, "a password")
			if (err != nil) != tt.wantErr {
				t.Fatalf("the sign-in answered %v: %v, want an error %v", tt.statuses, err, tt.wantErr)
			}
			if got := m.retries["POST /signin"]; got != tt.wantRepeats {
				t.Fatalf("%d repeats of POST /signin counted, want %d", got, tt.wantRepeats)
			}
			if got := m.realm.accessToken(player.String()); (got != "") == tt.wantErr {
				t.Fatalf("the realm keeps the access token %q after the sign-in answered %v", got, tt.statuses)
			}
		})
	}
}

// A renewal through BFF answered 503 is repeated the same way: a repeat
// that renews the tokens is no error of the run, a last try that fails is
// one, and every repeat is counted.
func TestARenewalAnswered503IsRepeated(t *testing.T) {
	for _, tt := range []struct {
		name        string
		statuses    []int
		wantRepeats int
		wantErrors  int
	}{
		{name: "200", statuses: []int{http.StatusOK}},
		{name: "a 503, then 200", statuses: []int{http.StatusServiceUnavailable, http.StatusOK}, wantRepeats: 1},
		{name: "401", statuses: []int{http.StatusUnauthorized}, wantErrors: 1},
		{name: "503 every time", statuses: []int{http.StatusServiceUnavailable}, wantRepeats: retryTries - 1, wantErrors: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bff := newFakeBFFAnswering(t, `{"access_token":"new","refresh_token":"renewed","expires_in":300,"refresh_expires_in":604800}`, tt.statuses...)
			tally := newBetTally()
			r := newRealm("http://keycloak.invalid", "", "", nil)
			r.pause = noPause
			r.renewThrough(bff.URL, bff.Client(), tally)
			r.keepPlayer("the-player", "ann@run.test", "a password", tokenAnswer{AccessToken: "old", RefreshToken: "r", ExpiresIn: 300})
			r.mu.Lock()
			r.tokens["the-player"].renewAt = time.Now().Add(-time.Second)
			r.mu.Unlock()

			r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })
			if got := r.refreshRetries(); got != tt.wantRepeats {
				t.Fatalf("%d repeats of POST /token/refresh counted, want %d", got, tt.wantRepeats)
			}
			tally.mu.Lock()
			errs, first := tally.errors, tally.firstError
			tally.mu.Unlock()
			if errs != tt.wantErrors {
				t.Fatalf("%d errors of the run, the first %q; want %d", errs, first, tt.wantErrors)
			}
			if renewed := r.accessToken("the-player") == "new"; renewed != (tt.wantErrors == 0) {
				t.Fatalf("the token renewed %v after the answers %v", renewed, tt.statuses)
			}
		})
	}
}
