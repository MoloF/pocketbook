package main

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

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

// Round 4 of T-0015 (the soak of CI): the players of a run all sign in
// before the load, and their tokens were all renewed in one wave late in the
// run, where the slopes are judged. Each is now renewed the first time at a
// point of its period the seed of the run draws: no 30 s of the period hold
// more than a quarter of the renewals, and every renewal comes before the
// token is within renewBefore of its expiry.
func TestTheRenewalsOfThePlayersAreSpreadOverThePeriod(t *testing.T) {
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
func TestTheRenewalsFollowTheSeedOfTheRun(t *testing.T) {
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
func TestATokenIsRenewedWhenItsTimeComes(t *testing.T) {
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
