package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// The realm of the stand and its clients (deploy/compose/keycloak): the
// harness makes the brand and some users of a run with the service account
// pocketbook-load. The staff sign in through pocketbook-dev, which denies a
// player (PR-100308); the players sign in through POST /signin of BFF and
// renew their tokens through POST /token/refresh, but for the strangers, who
// never register and so cannot sign in by an email: the harness signs them
// in through pocketbook-bff-signin, the client of BFF, the one client that
// still grants a player a token by its password.
const (
	realmName      = "pocketbook"
	loadClient     = "pocketbook-load"
	staffClient    = "pocketbook-dev"
	bffClient      = "pocketbook-bff-signin"
	playersGroup   = "/players"
	supportsGroup  = "/supports"
	financesGroup  = "/finances"
	adminsGroup    = "/admins"
	maxAnswerBytes = 1 << 20
	// renewBefore is how long before its expiry a token is renewed.
	renewBefore = 90 * time.Second
	// renewEvery is how often the tokens are looked over.
	renewEvery = 15 * time.Second
)

// realm is what the harness does in Keycloak: it makes the organization of
// the run, its users, signs them in, keeps their tokens fresh and removes
// the users and the organization afterwards. Every call has hangAfter.
type realm struct {
	baseURL      string // http://localhost:8080
	secret       string // of pocketbook-load
	signinSecret string // of pocketbook-bff-signin
	client       *http.Client
	// bffURL is the API of BFF, through which the tokens of the players are
	// renewed, once BFF runs, by bffClient, the client of the harness for
	// BFF; tally counts the renewals that fail as errors of the run, once the
	// bets have one.
	bffURL    string
	bffClient *http.Client
	tally     *betTally

	// phases draws the first renewal of every token (firstRenewal), from
	// the seed of the run once it is given (seedRenewals).
	phases *mathrand.Rand
	// pause is the wait before a renewal's repeat (retryPause); a test sets
	// its own.
	pause func(repeat int) time.Duration

	// brand is the id of the organization of the run.
	brand string
	mu    sync.Mutex
	// renewals is signalled on r.mu whenever a renewal in flight ends: an
	// erasure waits on it for the renewal of its own player.
	renewals *sync.Cond
	// users are the ids of the users of the run in the realm, to be
	// removed; ids are the same by user name.
	users []string
	ids   map[string]string
	// tokens are by the user name: the sub of the token, the player_id of
	// a player, which the harness knows a user by.
	tokens map[string]*session
	// refreshRepeats counts the renewals through BFF sent again after a 503.
	refreshRepeats int
}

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

// renewalStream tells the generator of the first renewals apart from the
// other generators the seed of a run may seed.
const renewalStream = 0x72656e6577

// renewalPeriod is how long a token of the lifetime is used before it is
// renewed: until renewBefore before it expires.
func renewalPeriod(lifetime time.Duration) time.Duration {
	return max(lifetime-renewBefore, 0)
}

func newRealm(baseURL, secret, signinSecret string, client *http.Client) *realm {
	r := &realm{
		baseURL: strings.TrimSuffix(baseURL, "/"), secret: secret, signinSecret: signinSecret, client: client,
		tokens: map[string]*session{}, ids: map[string]string{},
		phases: mathrand.New(mathrand.NewPCG(0, renewalStream)),
		pause:  retryPause,
	}
	r.renewals = sync.NewCond(&r.mu)
	return r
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
// where the slopes are judged (round 4 of T-0015). The caller holds r.mu.
func (r *realm) firstRenewal(issued time.Time, lifetime time.Duration) time.Time {
	period := renewalPeriod(lifetime)
	if period <= 0 {
		return issued
	}
	return issued.Add(time.Duration(r.phases.Int64N(int64(period))))
}

// tokenAnswer is the answer of the token endpoint, and of POST /signin and
// POST /token/refresh of BFF.
type tokenAnswer struct {
	AccessToken      string `json:"access_token"`
	RefreshToken     string `json:"refresh_token"`
	ExpiresIn        int    `json:"expires_in"`
	RefreshExpiresIn int    `json:"refresh_expires_in"`
}

// token asks the token endpoint of the realm with the form.
func (r *realm) token(ctx context.Context, form url.Values) (tokenAnswer, error) {
	var answer tokenAnswer
	err := r.call(ctx, http.MethodPost, r.baseURL+"/realms/"+realmName+"/protocol/openid-connect/token", "",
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

// call sends one request within hangAfter and reads its JSON answer into
// into, when into is not nil. A status other than want is an error that
// names it; the body of the request, which may hold a password, is never
// quoted.
func (r *realm) call(ctx context.Context, method, target, bearer, contentType string, body io.Reader, want int, into any) error {
	return r.callWith(ctx, r.client, method, target, bearer, contentType, body, want, into)
}

// callWith is call through the client given.
func (r *realm) callWith(ctx context.Context, client *http.Client, method, target, bearer, contentType string, body io.Reader, want int, into any) error {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return err
	}
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path.Base(request.URL.Path), err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return err
	}
	if response.StatusCode != want {
		return &statusError{call: method + " " + path.Base(request.URL.Path), status: response.StatusCode, want: want}
	}
	if into != nil {
		return json.Unmarshal(answer, into)
	}
	return nil
}

// statusError is an answer of another status than the call wanted.
type statusError struct {
	call         string
	status, want int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%s: status %d, want %d", e.call, e.status, e.want)
}

// unavailable says whether the call failed with an answer 503.
func unavailable(err error) bool {
	var answered *statusError
	return errors.As(err, &answered) && answered.status == http.StatusServiceUnavailable
}

// adminCall is a call of the admin API of the realm that creates something;
// it returns the id at the end of the Location of the answer.
func (r *realm) create(ctx context.Context, bearer, resource string, body any) (string, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.baseURL+"/admin/realms/"+realmName+"/"+resource, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+bearer)
	request.Header.Set("Content-Type", "application/json")
	response, err := r.client.Do(request)
	if err != nil {
		return "", fmt.Errorf("create %s: %w", resource, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxAnswerBytes))
	_ = response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("create %s: status %d, want 201", resource, response.StatusCode)
	}
	location := response.Header.Get("Location")
	if location == "" {
		return "", fmt.Errorf("create %s: the answer names no Location", resource)
	}
	return path.Base(location), nil
}

// open makes the organization of the run and the users the harness makes
// itself: strangers in the group of players and the staff in the groups of
// support, of finance and of admins, every one a member of the
// organization, and signs each of them in. It returns their ids, in the order of the groups given.
func (r *realm) open(ctx context.Context, name string, groups []userGroup) ([][]string, error) {
	bearer, err := r.admin(ctx)
	if err != nil {
		return nil, err
	}
	r.brand, err = r.create(ctx, bearer, "organizations", map[string]any{
		"name": name, "alias": name, "enabled": true,
		"domains": []map[string]string{{"name": name + ".test"}},
	})
	if err != nil {
		return nil, fmt.Errorf("the organization of the run: %w", err)
	}
	ids := make([][]string, len(groups))
	for g, group := range groups {
		for range group.count {
			// The realm keeps an opaque login and nothing personal
			// (PR-100303): the user name is a UUID v7, which the token
			// carries as its sub and BFF takes as the player.
			username := uuid.Must(uuid.NewV7()).String()
			password, err := newPassword()
			if err != nil {
				return nil, err
			}
			id, err := r.create(ctx, bearer, "users", map[string]any{
				"username": username, "enabled": true,
				"groups":      []string{group.path},
				"credentials": []map[string]any{{"type": "password", "value": password, "temporary": false}},
			})
			if err != nil {
				return nil, fmt.Errorf("a user of the run: %w", err)
			}
			r.keep(username, id)
			member, err := json.Marshal(id)
			if err != nil {
				return nil, err
			}
			err = r.call(ctx, http.MethodPost, r.baseURL+"/admin/realms/"+realmName+"/organizations/"+r.brand+"/members", bearer,
				"application/json", bytes.NewReader(member), http.StatusCreated, nil)
			if err != nil {
				return nil, fmt.Errorf("a member of the organization of the run: %w", err)
			}
			if err := r.signIn(ctx, username, password, group.path == playersGroup); err != nil {
				return nil, err
			}
			ids[g] = append(ids[g], username)
		}
	}
	return ids, nil
}

// keep notes the id of the user with the user name, so that the run can
// remove it at its end.
func (r *realm) keep(username, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.users = append(r.users, id)
	r.ids[username] = id
}

// addPlayer takes into the run a player that signed up through BFF: its
// user, made by BFF, has its player_id as its user name and must hold
// nothing personal — no email, no name, no attribute (PR-100303). The
// player signs in through BFF (keepPlayer), and the harness removes the
// user at the end.
func (r *realm) addPlayer(ctx context.Context, playerID string) error {
	bearer, err := r.admin(ctx)
	if err != nil {
		return err
	}
	var users []map[string]any
	query := url.Values{"username": {playerID}, "exact": {"true"}, "briefRepresentation": {"false"}}
	if err := r.call(ctx, http.MethodGet, r.baseURL+"/admin/realms/"+realmName+"/users?"+query.Encode(), bearer, "", nil, http.StatusOK, &users); err != nil {
		return fmt.Errorf("the user of the player %s: %w", playerID, err)
	}
	if len(users) != 1 {
		return fmt.Errorf("the realm has %d users named by the player %s, want one", len(users), playerID)
	}
	for _, personal := range []string{"email", "firstName", "lastName", "attributes"} {
		if value, found := users[0][personal]; found && value != "" && value != nil {
			return fmt.Errorf("the user of the player %s holds %s: the realm keeps a login and nothing personal", playerID, personal)
		}
	}
	id, _ := users[0]["id"].(string)
	r.keep(playerID, id)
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

// userGroup is a kind of user a run makes: how many, and the group of the
// realm that gives them their role (DEC-100124: roles through groups).
type userGroup struct {
	count int
	path  string
}

// newPassword is a password of a user of the run: random, and nowhere but
// in the memory of the harness and in k6, which signs in its own users.
func newPassword() (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return hex.EncodeToString(random), nil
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
		var answer tokenAnswer
		var err error
		if s.throughBFF {
			answer, err = r.refreshThroughBFF(ctx, bffURL, s.refresh)
		} else {
			answer, err = r.token(ctx, url.Values{"grant_type": {"refresh_token"}, "client_id": {staffClient}, "refresh_token": {s.refresh}})
		}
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
// from the realm, so no renewal of it may start: in the smoke of CI a wave
// of renewals and the erasures of the load met on one tick, and the renewal
// of the erased player was refused 401 and counted as an error of the run. A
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

// refreshRoute is the route of BFF that renews the tokens of a player.
const refreshRoute = "/token/refresh"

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

// userGone checks through the admin API that the user is no longer in the
// realm: 404 with the error of a missing user. DELETE /me answers 204 only
// once BFF has removed it, and this is where the run sees that it did.
func (r *realm) userGone(ctx context.Context, id string) error {
	bearer, err := r.admin(ctx)
	if err != nil {
		return err
	}
	var users []map[string]any
	query := url.Values{"username": {id}, "exact": {"true"}}
	if err := r.call(ctx, http.MethodGet, r.baseURL+"/admin/realms/"+realmName+"/users?"+query.Encode(), bearer, "", nil, http.StatusOK, &users); err != nil {
		return fmt.Errorf("the realm did not say whether the user is gone: %w", err)
	}
	if len(users) != 0 {
		return errors.New("the user is still in the realm")
	}
	return nil
}

// forget drops a user Keycloak has removed already, as DELETE /me does for
// an erased player: its token is no longer renewed, and close does not
// remove it a second time.
func (r *realm) forget(username string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.tokens, username)
	id := r.ids[username]
	delete(r.ids, username)
	r.users = slices.DeleteFunc(r.users, func(user string) bool { return user == id })
}

// close removes the users and the organization of the run, so that the
// realm of the stand does not grow with the runs. It returns the first
// thing it could not remove.
func (r *realm) close(ctx context.Context) error {
	if r.brand == "" && len(r.users) == 0 {
		return nil
	}
	bearer, err := r.admin(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range r.users {
		errs = append(errs, r.call(ctx, http.MethodDelete, r.baseURL+"/admin/realms/"+realmName+"/users/"+id, bearer, "", nil, http.StatusNoContent, nil))
	}
	if r.brand != "" {
		errs = append(errs, r.call(ctx, http.MethodDelete, r.baseURL+"/admin/realms/"+realmName+"/organizations/"+r.brand, bearer, "", nil, http.StatusNoContent, nil))
	}
	return errors.Join(errs...)
}
