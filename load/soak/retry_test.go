package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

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
