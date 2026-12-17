package load

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
)

const (
	// renewBefore is how long before its expiry a token is renewed.
	renewBefore = 90 * time.Second
	// renewEvery is how often the tokens are looked over.
	renewEvery = 15 * time.Second
	// renewalStream tells the generator of the first renewals apart from the
	// other generators the seed of a run may seed.
	renewalStream = 0x72656e6577
)

// refreshRoute is the route of BFF that renews the tokens of a player.
const refreshRoute = "/token/refresh"

// session is the token of a user and what renews it. A player is known to
// BFF by its email, which signs it in, and renews through BFF; the staff and
// the strangers by their user name.
type session struct {
	username, email, password string
	access, refresh           string
	expires                   time.Time
	// renewAt is when the token is renewed: at a point of its first period
	// the generator of the run draws, then a period after every renewal
	// (renewalPeriod).
	renewAt    time.Time
	throughBFF bool
	// renewing says that a renewal of this token is in flight, erasing that
	// the erasure of the player has begun. The two order the renewals
	// against DELETE /me: BFF removes the login of an erased player from
	// the realm, so a renewal beside the erasure is refused 401
	// (beginErasure, beginRenewal).
	renewing bool
	erasing  bool
}

// tokenAnswer is what the token endpoint answers, and what BFF answers POST
// /signin and POST /token/refresh.
type tokenAnswer struct {
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	ExpiresIn        int    `json:"expires_in"`
	RefreshExpiresIn int    `json:"refresh_expires_in"`
}

// renewalPeriod is how long a token of the lifetime is used before it is
// renewed: until renewBefore before it expires.
func renewalPeriod(lifetime time.Duration) time.Duration {
	return max(lifetime-renewBefore, 0)
}

// seedRenewals draws the first renewals of the tokens of the run from its
// seed: a run is repeated with the same renewals.
func (r *realm) seedRenewals(seed uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.phases = mathrand.New(mathrand.NewPCG(seed, renewalStream))
}

// firstRenewal is when a token issued at issued with the lifetime is
// renewed the first time: at a point of its first period drawn at random,
// so that the tokens of the players who all sign in before the load are
// renewed one by one over the run, at a steady rate, as players who do not
// sign in in lockstep renew theirs, and not all at once late in the run,
// where the slopes are judged. The caller holds r.mu.
func (r *realm) firstRenewal(issued time.Time, lifetime time.Duration) time.Time {
	period := renewalPeriod(lifetime)
	if period <= 0 {
		return issued
	}
	return issued.Add(time.Duration(r.phases.Int64N(int64(period))))
}

// token asks the token endpoint of the realm with the form.
func (r *realm) token(ctx context.Context, form url.Values) (tokenAnswer, error) {
	var answer tokenAnswer
	err := r.call(ctx, http.MethodPost, r.baseURL+"/realms/"+chain.RealmName+"/protocol/openid-connect/token", "",
		"application/x-www-form-urlencoded", strings.NewReader(form.Encode()), http.StatusOK, &answer)
	return answer, err
}

// admin returns a token of the service account for the admin API.
func (r *realm) admin(ctx context.Context) (string, error) {
	answer, err := r.token(ctx, url.Values{"grant_type": {"client_credentials"}, "client_id": {loadClient}, "client_secret": {r.secret}})
	if err != nil {
		return "", fmt.Errorf("the service account %s of Keycloak: %w", loadClient, err)
	}
	return answer.AccessToken, nil
}

// signIn signs a user the harness made in with its password and keeps its
// token: a member of the staff through pocketbook-dev, a stranger, a
// player, through the client of BFF, after which BFF renews its token.
func (r *realm) signIn(ctx context.Context, username, password string, player bool) error {
	form := url.Values{"grant_type": {"password"}, "client_id": {staffClient}, "username": {username}, "password": {password}}
	if player {
		form.Set("client_id", bffClient)
		form.Set("client_secret", r.signinSecret)
	}
	answer, err := r.token(ctx, form)
	if err != nil {
		return fmt.Errorf("sign a user of the run in: %w", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now, lifetime := time.Now(), time.Duration(answer.ExpiresIn)*time.Second
	r.tokens[username] = &session{
		username: username, password: password,
		access: answer.AccessToken, refresh: answer.RefreshToken,
		expires:    now.Add(lifetime),
		renewAt:    r.firstRenewal(now, lifetime),
		throughBFF: player,
	}
	return nil
}

// keepPlayer keeps the tokens POST /signin of BFF gave a player, with its
// email and password, which sign it in again, and renews them through BFF.
func (r *realm) keepPlayer(playerID, email, password string, answer tokenAnswer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now, lifetime := time.Now(), time.Duration(answer.ExpiresIn)*time.Second
	r.tokens[playerID] = &session{
		username: playerID, email: email, password: password,
		access: answer.AccessToken, refresh: answer.RefreshToken,
		expires:    now.Add(lifetime),
		renewAt:    r.firstRenewal(now, lifetime),
		throughBFF: true,
	}
}

// credentials returns the email and the password of a player of the run,
// which sign it in through BFF.
func (r *realm) credentials(id string) (string, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.tokens[id]
	if s == nil {
		return "", ""
	}
	return s.email, s.password
}

// accessToken returns the token of a user of the run, "" for a user the
// run did not make.
func (r *realm) accessToken(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.tokens[id]; s != nil {
		return s.access
	}
	return ""
}

// renew renews every token that expires within renewBefore, by its refresh
// token, until ctx is done: a player's through POST /token/refresh of BFF,
// once BFF runs, a member of the staff's through pocketbook-dev. A token
// that cannot be renewed is kept: its requests get 401, which the run counts
// as errors. A renewal through BFF that fails is an error of the run of its
// own, POST /token/refresh; one of the staff fails the run through failed. A
// player that is erasing itself is renewed no more (beginErasure).
func (r *realm) renew(ctx context.Context, failed func(error)) {
	ticker := time.NewTicker(renewEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		r.renewDue(ctx, failed)
	}
}

// renewDue renews, once, the tokens whose time of renewal has come, and
// those that expire within renewBefore whatever their time. A player whose
// erasure has begun is left alone: its login is leaving the realm.
func (r *realm) renewDue(ctx context.Context, failed func(error)) {
	r.mu.Lock()
	bffURL, now := r.bffURL, time.Now()
	due := map[string]session{}
	for id, s := range r.tokens {
		come := !s.renewAt.IsZero() && !now.Before(s.renewAt)
		if (come || s.expires.Sub(now) < renewBefore) && (!s.throughBFF || bffURL != "") && !s.erasing {
			due[id] = *s
		}
	}
	r.mu.Unlock()
	for id, s := range due {
		if !r.beginRenewal(id) {
			continue
		}
		answer, err := r.renewOne(ctx, bffURL, s)
		r.endRenewal(id, answer, err == nil)
		switch {
		case err == nil:
		case ctx.Err() != nil:
			// The run is ending.
		case s.throughBFF:
			r.failRefresh(err)
		default:
			failed(fmt.Errorf("renew a token of the staff of the run: %w", err))
		}
	}
}

// renewOne renews one token by its refresh token: a player's through BFF, a
// member of the staff's through pocketbook-dev.
func (r *realm) renewOne(ctx context.Context, bffURL string, s session) (tokenAnswer, error) {
	if s.throughBFF {
		return r.refreshThroughBFF(ctx, bffURL, s.refresh)
	}
	return r.token(ctx, url.Values{"grant_type": {"refresh_token"}, "client_id": {staffClient}, "refresh_token": {s.refresh}})
}

// beginRenewal takes the renewal of a token in hand and reports whether it
// may be sent: it may not for a user the run no longer knows, nor for a
// player whose erasure has begun.
func (r *realm) beginRenewal(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.tokens[id]
	if s == nil || s.erasing {
		return false
	}
	s.renewing = true
	return true
}

// endRenewal gives back what beginRenewal took and keeps the tokens of a
// renewal that went through. An erasure of the player waiting for it goes
// on from here: every refusal of a renewal is an error of the run, for the
// login the renewal used was still there while it was in flight.
func (r *realm) endRenewal(id string, answer tokenAnswer, renewed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.renewals.Broadcast()
	s := r.tokens[id]
	if s == nil {
		return
	}
	s.renewing = false
	if renewed {
		now, lifetime := time.Now(), time.Duration(answer.ExpiresIn)*time.Second
		s.access, s.refresh = answer.AccessToken, answer.RefreshToken
		s.expires, s.renewAt = now.Add(lifetime), now.Add(renewalPeriod(lifetime))
	}
}

// beginErasure marks the player whose erasure is about to be sent and waits
// for a renewal of its token in flight. From here on BFF removes its login
// from the realm, so no renewal of it may start: in a smoke run of CI a
// renewal wave met the load's erasures on one tick, and the erased player's
// renewal was refused 401 and counted as an error of the run. A
// renewal in flight ends before DELETE /me goes out, while the login is
// still there, so the erasure makes no renewal fail. It reports whether the
// run knew the player.
func (r *realm) beginErasure(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		s := r.tokens[id]
		if s == nil {
			return false
		}
		s.erasing = true
		if !s.renewing {
			return true
		}
		r.renewals.Wait()
	}
}

// refreshThroughBFF renews a player's tokens through BFF's POST
// /token/refresh: a new access token and a new refresh token. BFF answers
// 503 when its Keycloak call does not fit BFF_KEYCLOAK_TIMEOUT, the wait for
// one of its two connections included, or when its limit on token-free
// routes is full; a client repeats the renewal then (whileUnavailable), and
// every repeat is counted.
func (r *realm) refreshThroughBFF(ctx context.Context, bffURL, refresh string) (tokenAnswer, error) {
	body, err := json.Marshal(map[string]string{"refresh_token": refresh})
	if err != nil {
		return tokenAnswer{}, err
	}
	r.mu.Lock()
	client := r.bffClient
	r.mu.Unlock()
	var answer tokenAnswer
	whileUnavailable(ctx, r.pause, func() bool {
		answer = tokenAnswer{}
		err = r.callWith(ctx, client, http.MethodPost, bffURL+refreshRoute, "", "application/json", bytes.NewReader(body), http.StatusOK, &answer)
		return unavailable(err)
	}, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.refreshRepeats++
	})
	if err != nil {
		return tokenAnswer{}, err
	}
	if answer.AccessToken == "" || answer.RefreshToken == "" {
		return tokenAnswer{}, errors.New("the answer holds no access token and refresh token")
	}
	return answer, nil
}

// refreshRetries is how many renewals through BFF were repeated after a
// 503.
func (r *realm) refreshRetries() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refreshRepeats
}

// failRefresh counts a renewal through BFF that failed as an error of the
// run, once the bets have a tally.
func (r *realm) failRefresh(err error) {
	r.mu.Lock()
	tally := r.tally
	r.mu.Unlock()
	if tally != nil {
		tally.fail("POST "+refreshRoute, err)
	}
}

// renewThrough makes the renewals of the players go through BFF at url and
// count their failures in tally, once BFF runs and the bets have a tally.
func (r *realm) renewThrough(url string, client *http.Client, tally *betTally) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bffURL, r.bffClient, r.tally = url, client, tally
}
