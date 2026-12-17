package load

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitForStep is how long a step of a test of the renewals may take before
// the test calls it a hang: generous, so that a loaded runner does not fail
// a test that only waits for a goroutine.
const waitForStep = 30 * time.Second

// firstRenewalsOf keeps n players who sign in at once with tokens of the
// lifetime, in a realm seeded with seed, and returns how long after its
// sign-in each is renewed the first time.
func firstRenewalsOf(t *testing.T, seed uint64, n int, lifetime time.Duration) []time.Duration {
	t.Helper()
	r := newRealm("http://keycloak.invalid", "", "", nil)
	r.seedRenewals(seed)
	before := time.Now()
	for i := range n {
		r.keepPlayer(fmt.Sprintf("player-%d", i), "", "", tokenAnswer{AccessToken: "a", RefreshToken: "r", ExpiresIn: int(lifetime / time.Second)})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	offsets := make([]time.Duration, 0, n)
	for i := range n {
		s := r.tokens[fmt.Sprintf("player-%d", i)]
		offsets = append(offsets, s.renewAt.Sub(before))
	}
	return offsets
}

// The players of a run all sign in before the load, and their tokens were
// all renewed in one wave late in the run, where the slopes are judged. Each
// is now renewed the first time at a point of its period the run's seed
// draws: no 30 s of the period hold more than a quarter of the renewals, and
// every renewal comes before the token is within renewBefore of its expiry.
func TestFirstRenewal_spread(t *testing.T) {
	const players = 117
	lifetime := 300 * time.Second
	period := renewalPeriod(lifetime)
	offsets := firstRenewalsOf(t, 20261212, players, lifetime)

	buckets := make([]int, (period+29*time.Second)/(30*time.Second))
	for _, offset := range offsets {
		if offset < 0 || offset > period+time.Second {
			t.Fatalf("a first renewal %s after the sign-in, want within the period %s", offset, period)
		}
		buckets[min(int(offset/(30*time.Second)), len(buckets)-1)]++
	}
	for i, count := range buckets {
		if count > players/4 || count == 0 {
			t.Fatalf("the first renewals by 30 s of the period are %v, want none empty and none above %d: bucket %d holds %d", buckets, players/4, i, count)
		}
	}
}

// The same seed draws the same renewals, another seed others: a run is
// repeated with the renewals it had.
func TestSeedRenewals_repeatable(t *testing.T) {
	round := func(offsets []time.Duration) []time.Duration {
		out := make([]time.Duration, len(offsets))
		for i, offset := range offsets {
			out[i] = offset.Round(100 * time.Millisecond)
		}
		return out
	}
	first := round(firstRenewalsOf(t, 7, 20, 300*time.Second))
	again := round(firstRenewalsOf(t, 7, 20, 300*time.Second))
	other := round(firstRenewalsOf(t, 8, 20, 300*time.Second))
	if !slices.Equal(first, again) {
		t.Fatalf("one seed drew %v and then %v, want the same renewals", first, again)
	}
	if slices.Equal(first, other) {
		t.Fatalf("two seeds drew the same renewals %v", first)
	}
}

// A token whose time of renewal has come is renewed, though it is far from
// its expiry, and its next renewal is a period after; one whose time has not
// come is left alone.
func TestRenewDue_whenItsTimeComes(t *testing.T) {
	stand := newFakeStand(t)
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	r.renewThrough(stand.URL, newBFFClient(), newBetTally())
	long := tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-player", ExpiresIn: 300}
	r.keepPlayer("the-player", "ann@run.test", "a password", long)
	r.keepPlayer("a-later-player", "bob@run.test", "a password", tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-later", ExpiresIn: 300})
	r.mu.Lock()
	r.tokens["the-player"].renewAt = time.Now().Add(-time.Second)
	r.tokens["a-later-player"].renewAt = time.Now().Add(time.Hour)
	r.mu.Unlock()

	r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })
	stand.mu.Lock()
	refreshes := slices.Clone(stand.refreshes)
	stand.mu.Unlock()
	if len(refreshes) != 1 || refreshes[0] != "refresh-of-the-player" {
		t.Fatalf("BFF renewed %v, want the token whose time has come and no other", refreshes)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	next := time.Until(r.tokens["the-player"].renewAt)
	if lifetime := time.Until(r.tokens["the-player"].expires); next < lifetime-renewBefore-5*time.Second || next > lifetime-renewBefore+5*time.Second {
		t.Fatalf("the next renewal is in %s, want a period later, %s before the expiry in %s", next, renewBefore, lifetime)
	}
}

// The players' tokens are renewed through BFF's POST /token/refresh, the
// staff's through pocketbook-dev. A renewal through BFF that fails is an
// error of the run, under its route.
func TestRenewDue_routes(t *testing.T) {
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

// In a smoke run of CI the erasures of the load, which start halfway
// through, fell on a tick of the renewals, and a player that had just erased
// itself had its token renewed — POST /token/refresh: status 401, want 200,
// one error over the budget of the smoke. A player whose erasure has begun
// is renewed no more, and the others are.
func TestRenewDue_skipsAnErasingPlayer(t *testing.T) {
	stand := newFakeStand(t)
	tally := newBetTally()
	r := newRealm(stand.URL, "", fakeSigninSecret, stand.Client())
	r.renewThrough(stand.URL, newBFFClient(), tally)
	r.keepPlayer("the-eraser", "ann@run.test", "a password", tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-eraser", ExpiresIn: 300})
	r.keepPlayer("the-player", "bob@run.test", "a password", tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-player", ExpiresIn: 300})
	r.mu.Lock()
	for _, s := range r.tokens {
		s.renewAt = time.Now().Add(-time.Second)
	}
	r.mu.Unlock()

	// DELETE /me of the eraser, as the load sends it: BFF removes its login
	// from the realm, which refuses its refresh token from then on.
	if !r.beginErasure("the-eraser") {
		t.Fatal("the erasure did not find the player of the run")
	}
	stand.mu.Lock()
	stand.erased["refresh-of-the-eraser"] = true
	stand.mu.Unlock()

	r.renewDue(context.Background(), func(err error) { t.Fatalf("a renewal of the staff failed: %v", err) })

	stand.mu.Lock()
	tries, renewed := stand.refreshTries, slices.Clone(stand.refreshes)
	stand.mu.Unlock()
	if tries != 1 || !slices.Equal(renewed, []string{"refresh-of-the-player"}) {
		t.Fatalf("%d renewals were sent and %v went through; want the one of the player that is not erasing itself and no other", tries, renewed)
	}
	if got := r.accessToken("the-eraser"); got != "old" {
		t.Fatalf("the access token of the player that is erasing itself is %q, want the one it signed in with", got)
	}
	tally.mu.Lock()
	defer tally.mu.Unlock()
	if tally.errors != 0 {
		t.Fatalf("the renewals beside an erasure: %d errors, the first %q; want none, for the login of the player is being removed", tally.errors, tally.firstError)
	}
}

// erasingMarked waits until the erasure of the player has marked its
// session, which beginErasure does before it waits for a renewal in flight.
func erasingMarked(t *testing.T, r *realm, id string) {
	t.Helper()
	deadline := time.Now().Add(waitForStep)
	for {
		r.mu.Lock()
		s := r.tokens[id]
		marked := s != nil && s.erasing
		r.mu.Unlock()
		if marked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the erasure of the player %s did not mark its session within %s", id, waitForStep)
		}
		runtime.Gosched()
	}
}

// A renewal of the token of a player is in flight when its erasure begins:
// the erasure waits for it, so that POST /token/refresh and DELETE /me of
// one player never overlap. The login is still there while the renewal is in
// flight, so the realm answers it, and the run counts no error.
func TestBeginErasure_waitsForRenewal(t *testing.T) {
	inFlight, release := make(chan struct{}), make(chan struct{})
	letGo := sync.OnceFunc(func() { close(release) })
	// answered is set before the answer of the renewal goes out: the
	// erasure may begin only after it.
	var answered atomic.Bool
	stand := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		inFlight <- struct{}{}
		<-release
		answered.Store(true)
		_, _ = w.Write([]byte(`{"access_token":"new","refresh_token":"refresh-of-the-eraser","expires_in":300,"refresh_expires_in":604800}`))
	}))
	t.Cleanup(stand.Close)
	t.Cleanup(letGo)
	tally := newBetTally()
	r := newRealm(stand.URL, "", "", stand.Client())
	r.renewThrough(stand.URL, stand.Client(), tally)
	r.keepPlayer("the-eraser", "ann@run.test", "a password", tokenAnswer{AccessToken: "old", RefreshToken: "refresh-of-the-eraser", ExpiresIn: 300})
	r.mu.Lock()
	r.tokens["the-eraser"].renewAt = time.Now().Add(-time.Second)
	r.mu.Unlock()

	staffFailed := make(chan error, 1)
	renewalsDone := make(chan struct{})
	go func() {
		defer close(renewalsDone)
		r.renewDue(context.Background(), func(err error) { staffFailed <- err })
	}()
	select {
	case <-inFlight:
	case <-renewalsDone:
		t.Fatal("the renewals ended without a renewal of the player whose time had come")
	}

	// The erasure marks the session and waits for the renewal in flight: it
	// says what the answer of the renewal was when it went on.
	began := make(chan bool, 1)
	go func() { r.beginErasure("the-eraser"); began <- answered.Load() }()
	erasingMarked(t, r, "the-eraser")
	letGo()
	select {
	case afterTheAnswer := <-began:
		if !afterTheAnswer {
			t.Fatal("the erasure of a player went on before the renewal of its token was answered: DELETE /me and POST /token/refresh race, and the renewal is refused 401")
		}
	case <-time.After(waitForStep):
		t.Fatalf("the erasure of the player did not go on within %s of the answer of the renewal", waitForStep)
	}
	select {
	case <-renewalsDone:
	case <-time.After(waitForStep):
		t.Fatalf("the renewals did not end within %s of the answer", waitForStep)
	}

	select {
	case err := <-staffFailed:
		t.Fatalf("a renewal of the staff failed: %v", err)
	default:
	}
	if got := r.accessToken("the-eraser"); got != "new" {
		t.Fatalf("the access token after the renewal is %q, want the new one: the renewal went through before the erasure", got)
	}
	tally.mu.Lock()
	defer tally.mu.Unlock()
	if tally.errors != 0 {
		t.Fatalf("a renewal beside an erasure: %d errors, the first %q; want none", tally.errors, tally.firstError)
	}
}
