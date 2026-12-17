package load

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/MoloF/pocketbook/load/soak/profile"
)

// testToken is the canary marker of the tests, in a run token's form.
const testToken = "piiabcdefgh012345678"

// A limit is an amount: written another way it is the same limit, and an
// empty one is none.
func TestSameLimit(t *testing.T) {
	tests := []struct {
		a, b string
		same bool
	}{
		{"150", "150", true},
		{"150", "150.000000000000000000", true},
		{"150.5", "150.50", true},
		{"", "", true},
		{"150", "", false},
		{"", "0", false},
		{"150", "151", false},
		{"not an amount", "not an amount", false},
	}
	for _, tt := range tests {
		if got := sameLimit(tt.a, tt.b); got != tt.same {
			t.Errorf("sameLimit(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.same)
		}
	}
}

// Every player's personal values hold the marker of the run, and two
// players' differ.
func TestPersonalValues_holdTheMarker(t *testing.T) {
	for i := range 3 {
		for _, value := range []string{personalName(testToken, i), personalEmail(testToken, i, "run-x"), personalDocument(testToken, i)} {
			if !strings.Contains(value, testToken) {
				t.Errorf("%q does not hold the marker", value)
			}
		}
	}
	if personalEmail(testToken, 1, "run-x") == personalEmail(testToken, 2, "run-x") {
		t.Error("two players share an email")
	}
	if len(personalDocument(testToken, profile.PlayerCount+profile.EraserCount)) > 64 || len(personalEmail(testToken, profile.PlayerCount+profile.EraserCount, "run-20261212t070000")) > 254 {
		t.Error("a personal value is longer than player-service takes")
	}
}

// Every player of the run signs up through BFF with its own
// Idempotency-Key and a password of eight characters at least, the noisy
// player, the users of k6 and the probe among them, and signs in through BFF
// by its email: the realm keeps its tokens, which BFF renews, and the realm
// of the stand is never asked for a player's token. k6 gets the email and the
// password of its users.
func TestSignUp_throughBFF(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	m := newMeRun(stand.URL, stand.Client(), r, uuid.Must(uuid.NewV7()), "markertoken", "run-test", newBetTally(), 3)
	if err := m.signUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	stand.mu.Lock()
	defer stand.mu.Unlock()
	if len(stand.keys) != m.registered() || m.registered() != profile.PlayerCount+profile.EraserCount+3 {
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

// A sign-in of the load that is refused is an error of the run, under POST
// /signin, and its time is measured.
func TestSignInOne_measuredAndJudged(t *testing.T) {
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
