package load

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

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
)

const (
	loadClient    = "pocketbook-load"
	staffClient   = "pocketbook-dev"
	bffClient     = "pocketbook-bff-signin"
	playersGroup  = "/players"
	supportsGroup = "/supports"
	financesGroup = "/finances"
	adminsGroup   = "/admins"
)

// realm is what the harness does in Keycloak: it makes the organization of
// the run, its users, signs them in, keeps their tokens fresh and removes
// the users and the organization afterwards. Every call has harness.HangAfter.
type realm struct {
	baseURL      string // http://localhost:8080
	secret       string // of pocketbook-load
	signinSecret string // of pocketbook-bff-signin
	client       *http.Client
	// bffURL is BFF's API, through which the players' tokens are renewed once
	// BFF runs, by bffClient, the harness's client for BFF; tally counts the
	// renewals that fail as errors of the run, once the bets have one.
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
	Brand string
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

// call sends one request within harness.HangAfter and reads its JSON answer
// into, when into is not nil. A status other than want is an error that
// names it; the body of the request, which may hold a password, is never
// quoted.
func (r *realm) call(ctx context.Context, method, target, bearer, contentType string, body io.Reader, want int, into any) error {
	return r.callWith(ctx, r.client, method, target, bearer, contentType, body, want, into)
}

// callWith is call through the client given.
func (r *realm) callWith(ctx context.Context, client *http.Client, method, target, bearer, contentType string, body io.Reader, want int, into any) error {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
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
	answer, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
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

// create is a call of the admin API of the realm that makes something; it
// returns the id at the end of the Location of the answer.
func (r *realm) create(ctx context.Context, bearer, resource string, body any) (string, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.baseURL+"/admin/realms/"+chain.RealmName+"/"+resource, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+bearer)
	request.Header.Set("Content-Type", "application/json")
	response, err := r.client.Do(request)
	if err != nil {
		return "", fmt.Errorf("create %s: %w", resource, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, harness.MaxAnswerBytes))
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

// userGroup is a kind of user a run makes: how many, and the group of the
// realm that gives them their role.
type userGroup struct {
	count int
	path  string
}

// open makes the run's organization and the users the harness makes itself:
// strangers in the players' group and the staff in the support, finance and
// admin groups, every one a member of the organization, and signs each of
// them in. It returns their ids, in the order of the groups given.
func (r *realm) open(ctx context.Context, name string, groups []userGroup) ([][]string, error) {
	bearer, err := r.admin(ctx)
	if err != nil {
		return nil, err
	}
	r.Brand, err = r.create(ctx, bearer, "organizations", map[string]any{
		"name": name, "alias": name, "enabled": true,
		"domains": []map[string]string{{"name": name + ".test"}},
	})
	if err != nil {
		return nil, fmt.Errorf("the organization of the run: %w", err)
	}
	ids := make([][]string, len(groups))
	for g, group := range groups {
		for range group.count {
			username, err := r.openUser(ctx, bearer, group)
			if err != nil {
				return nil, err
			}
			ids[g] = append(ids[g], username)
		}
	}
	return ids, nil
}

// openUser makes one user of the group, takes it into the organization of
// the run and signs it in. The realm keeps an opaque login and nothing
// personal: the user name is a UUID v7, which the token carries as its sub
// and BFF takes as the player.
func (r *realm) openUser(ctx context.Context, bearer string, group userGroup) (string, error) {
	username := uuid.Must(uuid.NewV7()).String()
	password, err := newPassword()
	if err != nil {
		return "", err
	}
	id, err := r.create(ctx, bearer, "users", map[string]any{
		"username": username, "enabled": true,
		"groups":      []string{group.path},
		"credentials": []map[string]any{{"type": "password", "value": password, "temporary": false}},
	})
	if err != nil {
		return "", fmt.Errorf("a user of the run: %w", err)
	}
	r.keep(username, id)
	member, err := json.Marshal(id)
	if err != nil {
		return "", err
	}
	err = r.call(ctx, http.MethodPost, r.baseURL+"/admin/realms/"+chain.RealmName+"/organizations/"+r.Brand+"/members", bearer,
		"application/json", bytes.NewReader(member), http.StatusCreated, nil)
	if err != nil {
		return "", fmt.Errorf("a member of the organization of the run: %w", err)
	}
	if err := r.signIn(ctx, username, password, group.path == playersGroup); err != nil {
		return "", err
	}
	return username, nil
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
// nothing personal — no email, no name, no attribute. The player signs in
// through BFF (keepPlayer), and the harness removes the user at the end.
func (r *realm) addPlayer(ctx context.Context, playerID string) error {
	bearer, err := r.admin(ctx)
	if err != nil {
		return err
	}
	var users []map[string]any
	query := url.Values{"username": {playerID}, "exact": {"true"}, "briefRepresentation": {"false"}}
	err = r.call(ctx, http.MethodGet, r.baseURL+"/admin/realms/"+chain.RealmName+"/users?"+query.Encode(), bearer, "", nil, http.StatusOK, &users)
	if err != nil {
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

// newPassword is a password of a user of the run: random, and nowhere but
// in the memory of the harness and in k6, which signs in its own users.
func newPassword() (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return hex.EncodeToString(random), nil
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
	err = r.call(ctx, http.MethodGet, r.baseURL+"/admin/realms/"+chain.RealmName+"/users?"+query.Encode(), bearer, "", nil, http.StatusOK, &users)
	if err != nil {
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
	if r.Brand == "" && len(r.users) == 0 {
		return nil
	}
	bearer, err := r.admin(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, id := range r.users {
		errs = append(errs, r.call(ctx, http.MethodDelete, r.baseURL+"/admin/realms/"+chain.RealmName+"/users/"+id, bearer, "", nil, http.StatusNoContent, nil))
	}
	if r.Brand != "" {
		organization := r.baseURL + "/admin/realms/" + chain.RealmName + "/organizations/" + r.Brand
		errs = append(errs, r.call(ctx, http.MethodDelete, organization, bearer, "", nil, http.StatusNoContent, nil))
	}
	return errors.Join(errs...)
}
