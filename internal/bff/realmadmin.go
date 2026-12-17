package bff

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// accounts are the logins of the players in the realm. Keycloak keeps for a
// player an opaque login and nothing personal: the user name is the
// player_id, with the password, the role and the brand, and no email and no
// name (PR-100303). The email lives in player-service, encrypted.
type accounts interface {
	// brandExists tells whether the realm has the organization of the
	// brand.
	brandExists(ctx context.Context, brandID string) (bool, error)
	// makeLogin makes the login of a player of the brand and makes it a
	// member of the brand. known is the id of a login a sign-up of the
	// player made before, which takes the password of this one; a new login
	// has its id given to record before it is made a member. searched is
	// true when a login made before had no id recorded and was found by its
	// user name. A login that cannot be made a member of its brand stays,
	// and a repeat of the sign-up with the same Idempotency-Key makes it one.
	makeLogin(ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error) (searched bool, err error)
	// signIn signs the player in by its player_id; errWrongCredentials when
	// the realm refuses the password or knows no such login,
	// errClientRefused when it refuses the client of BFF.
	signIn(ctx context.Context, playerID, password string) (signedIn, error)
	// refresh renews the tokens of a refresh token, through the client
	// that issued it; errWrongCredentials for a refresh token the realm
	// does not take.
	refresh(ctx context.Context, refreshToken string) (signedIn, error)
	// logout ends the session of a refresh token in the realm, through the
	// client that issued it: the token is refused from then on. A session
	// that is over already is no error.
	logout(ctx context.Context, refreshToken string) error
	// exchangeCode trades the code of a sign-in of the staff, with the
	// verifier of its PKCE, for the tokens and the ID token, through the
	// client of the staff; errWrongCredentials for a code or a verifier the
	// realm does not take. An answer without an ID token is errNoIDToken
	// with the tokens all the same: the realm holds their session, which
	// the caller ends.
	exchangeCode(ctx context.Context, code, verifier string) (tokens signedIn, idToken string, err error)
	// removeLogin removes the login of the id; one that is gone already is
	// no error.
	removeLogin(ctx context.Context, loginID string) error
	// remove finds the login of the player by its user name and removes it,
	// when no id of it is recorded; one that is gone already is no error.
	remove(ctx context.Context, playerID string) error
}

// signedIn is what POST /signin and POST /token/refresh give the player: a
// short access token and a long refresh token, with their lifetimes in
// seconds, which the realm sets (PR-100308).
type signedIn struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int    `json:"expires_in"`
	RefreshToken     string `json:"refresh_token"`
	RefreshExpiresIn int    `json:"refresh_expires_in"`
}

// tokenAnswer is the answer of the token endpoint to a grant: the tokens
// of signedIn, and the ID token of a grant that asked for openid.
type tokenAnswer struct {
	signedIn
	IDToken string `json:"id_token"`
}

// errWrongCredentials is the refusal of a grant by the realm, invalid_grant:
// a wrong password, no such login, or a refresh token it does not take.
var errWrongCredentials = errors.New("the realm refused the credentials")

// errNoIDToken is an answer to the code of a sign-in of the staff that
// carries the tokens and no ID token: the client of the staff does not ask
// for the scope openid, an error of the setup of the realm.
var errNoIDToken = errors.New("the realm gave no id_token")

// errClientRefused is the refusal of the client of BFF by the realm,
// invalid_client or unauthorized_client: its secret or its settings are
// wrong. It is never a wrong password of the player.
var errClientRefused = errors.New("the realm refused the client of BFF")

// maxRealmAnswerBytes bounds what BFF reads of an answer of Keycloak.
const maxRealmAnswerBytes = 64 << 10

// playersGroup is the group of the realm that gives a user the role player.
const playersGroup = "/players"

// userNotFound is the error the admin API answers 404 with for a user it
// does not have. A 404 with another error, "Realm not found." for one, is a
// wrong address of BFF, not a user removed before.
const userNotFound = "User not found"

// organizationNotFound is the errorMessage of a 404 for an organization the
// realm does not have (Keycloak 26.8), which tells a brand that is not there
// from a wrong address.
const organizationNotFound = "Organization not found."

// realmAdmin keeps the logins of the players through the admin API of the
// realm, as the service account pocketbook-bff-admin, which may manage users
// and organizations and nothing else, and signs players in and renews their
// tokens through the confidential client pocketbook-bff-signin. The staff
// signs in through the confidential client pocketbook-bff-staff, whose code
// it trades. Each call of the admin API asks for a token by the client
// credentials first: a sign-up and an erasure are rare, and a token kept
// between them would be one more secret in memory. Two connections at the
// most, each call within its deadline.
type realmAdmin struct {
	adminURL      string
	tokenURL      string
	logoutURL     string
	clientID      string
	secret        string
	signinClient  string
	signinSecret  string
	staffClient   string
	staffSecret   string
	staffRedirect string
	timeout       time.Duration
	client        *http.Client
	// connectionWaits times each call's wait for one of the two
	// connections, which shares the call's deadline with Keycloak's answer.
	connectionWaits prometheus.Histogram
}

// connectionWaitBuckets reach past BFF_KEYCLOAK_TIMEOUT's default, 750 ms:
// a call never waits longer than its deadline.
var connectionWaitBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5}

func newRealmAdmin(cfg Config) *realmAdmin {
	return &realmAdmin{
		adminURL:      strings.TrimSuffix(cfg.KeycloakAdminURL, "/"),
		tokenURL:      cfg.KeycloakTokenURL,
		logoutURL:     cfg.KeycloakLogoutURL,
		clientID:      cfg.KeycloakAdminClient,
		secret:        cfg.KeycloakAdminSecret,
		signinClient:  cfg.KeycloakSigninClient,
		signinSecret:  cfg.KeycloakSigninSecret,
		staffClient:   cfg.KeycloakStaffClient,
		staffSecret:   cfg.KeycloakStaffSecret,
		staffRedirect: cfg.StaffRedirectURL,
		timeout:       cfg.KeycloakTimeout,
		client: &http.Client{Transport: &http.Transport{
			MaxConnsPerHost:     2,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     time.Minute,
		}},
		connectionWaits: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "bff_keycloak_connection_wait_seconds",
			Help: "How long a call to Keycloak waited for a connection: an idle one, a free one of the two, or a new one dialled. " +
				"A call that never got one counts until it gave up.",
			Buckets: connectionWaitBuckets,
		}),
	}
}

func (r *realmAdmin) collectors() []prometheus.Collector {
	return []prometheus.Collector{r.connectionWaits}
}

// brandExists reads the organization of the brand: 200 is a brand, a 404
// that names the organization as missing is none, anything else a failure.
func (r *realmAdmin) brandExists(ctx context.Context, brandID string) (bool, error) {
	token, err := r.token(ctx)
	if err != nil {
		return false, err
	}
	status, answer, _, err := r.admin(ctx, token, http.MethodGet, r.adminURL+"/organizations/"+url.PathEscape(brandID), nil)
	switch {
	case err != nil:
		return false, fmt.Errorf("read the organization of the brand: %w", err)
	case status == http.StatusOK:
		return true, nil
	case status == http.StatusNotFound && realmErrorMessage(answer) == organizationNotFound:
		return false, nil
	}
	return false, fmt.Errorf("read the organization of the brand: status %d, %q", status, realmError(answer))
}

// makeLogin makes the user of the player: its user name the player_id, its
// password, the group of players and the membership of its brand, which the
// token names. Nothing else: no email, no name, no attribute. One token of
// the service account serves every call.
//
// A login a sign-up of the player made before is reached by its id, known,
// with no search: the search of users is the one call of the admin API the
// fine-grained permissions make slow, about 70 ms on a laptop whatever the
// number of users, and it timed out on a runner of CI (round 4 of T-0015).
// It takes the password of this sign-up. A known id the realm no longer has
// is a login to make anew. The realm picks the id of a new user, whatever id
// the request names, so the id is given to record as soon as the realm
// answers it, before its membership, so that a repeat after a failure of the
// membership finds it. A user name the realm has already,
// with no id recorded, is the login of a sign-up that failed between the
// two: it is found by a search, searched, and its id recorded.
//
// A membership that fails is an error and the login stays: it cannot sign
// in, because player-service finds the player by its email only once the
// registration is finished, and the repeat finishes it. It is never removed
// here: a parallel repeat of the same sign-up may have made it and finished
// the registration with it.
func (r *realmAdmin) makeLogin(ctx context.Context, playerID, password, brandID, known string, record func(context.Context, string) error) (bool, error) {
	token, err := r.token(ctx)
	if err != nil {
		return false, err
	}
	id, searched := known, false
	if id != "" {
		switch err := r.setPassword(ctx, token, id, password); {
		case errors.Is(err, errLoginGone):
			id = ""
		case err != nil:
			return false, err
		}
	}
	if id == "" {
		if id, searched, err = r.newLogin(ctx, token, playerID, password); err != nil {
			return searched, err
		}
		if err := record(ctx, id); err != nil {
			return searched, fmt.Errorf("record the id of the login of the player: %w", err)
		}
	}
	member, err := json.Marshal(id)
	if err != nil {
		return searched, err
	}
	status, answer, _, err := r.admin(ctx, token, http.MethodPost, r.adminURL+"/organizations/"+url.PathEscape(brandID)+"/members", member)
	if err != nil {
		return searched, fmt.Errorf("make the player a member of its brand: %w", err)
	}
	if status != http.StatusCreated && status != http.StatusConflict {
		return searched, fmt.Errorf("make the player a member of its brand: status %d, %q", status, realmError(answer))
	}
	return searched, nil
}

// newLogin makes the user of the player and returns its id. A user name the
// realm has already is a login made before whose id was not recorded: it is
// found by a search, searched, and takes the password.
func (r *realmAdmin) newLogin(ctx context.Context, token, playerID, password string) (id string, searched bool, err error) {
	user, err := json.Marshal(map[string]any{
		"username": playerID,
		"enabled":  true,
		"groups":   []string{playersGroup},
		"credentials": []map[string]any{
			{"type": "password", "value": password, "temporary": false},
		},
	})
	if err != nil {
		return "", false, err
	}
	status, answer, location, err := r.admin(ctx, token, http.MethodPost, r.adminURL+"/users", user)
	switch {
	case err != nil:
		return "", false, fmt.Errorf("make the user of the player: %w", err)
	case status == http.StatusCreated && location != "":
		return path.Base(location), false, nil
	case status != http.StatusConflict:
		return "", false, fmt.Errorf("make the user of the player: status %d, %q", status, realmError(answer))
	}
	ids, err := r.userIDs(ctx, token, playerID)
	if err != nil {
		return "", true, err
	}
	if len(ids) != 1 {
		return "", true, fmt.Errorf("the user of the player: the realm has %d users of its name", len(ids))
	}
	return ids[0], true, r.setPassword(ctx, token, ids[0], password)
}

// errLoginGone is a login whose id the realm no longer has.
var errLoginGone = errors.New("the realm has no login of the id")

// setPassword gives the user of the id the password, errLoginGone when the
// realm has no user of it.
func (r *realmAdmin) setPassword(ctx context.Context, token, id, password string) error {
	credential, err := json.Marshal(map[string]any{"type": "password", "value": password, "temporary": false})
	if err != nil {
		return err
	}
	status, answer, _, err := r.admin(ctx, token, http.MethodPut, r.adminURL+"/users/"+url.PathEscape(id)+"/reset-password", credential)
	switch {
	case err != nil:
		return fmt.Errorf("set the password of the user of the player: %w", err)
	case status == http.StatusNoContent:
		return nil
	case status == http.StatusNotFound && realmError(answer) == userNotFound:
		return errLoginGone
	}
	return fmt.Errorf("set the password of the user of the player: status %d, %q", status, realmError(answer))
}

// signIn asks the realm for the tokens of the player by its player_id and
// its password, through the confidential client of the sign-in.
func (r *realmAdmin) signIn(ctx context.Context, playerID, password string) (signedIn, error) {
	token, err := r.grant(ctx, url.Values{
		"grant_type":    {"password"},
		"client_id":     {r.signinClient},
		"client_secret": {r.signinSecret},
		"username":      {playerID},
		"password":      {password},
	})
	if err != nil {
		return signedIn{}, fmt.Errorf("sign the player in: %w", err)
	}
	return token.signedIn, nil
}

// refresh asks the realm for new tokens by a refresh token, through the
// client that issued it: the realm renews a token through its own client
// only.
func (r *realmAdmin) refresh(ctx context.Context, refreshToken string) (signedIn, error) {
	client, secret := r.clientOf(refreshToken)
	token, err := r.grant(ctx, url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {client},
		"client_secret": {secret},
		"refresh_token": {refreshToken},
	})
	if err != nil {
		return signedIn{}, fmt.Errorf("renew the tokens: %w", err)
	}
	return token.signedIn, nil
}

// logout ends the session of the refresh token at the logout endpoint of
// the realm, through the client that issued the token. invalid_grant is a
// session that is over already: ended. invalid_client and
// unauthorized_client are BFF's, errClientRefused; any other answer is a
// failure.
func (r *realmAdmin) logout(ctx context.Context, refreshToken string) error {
	client, secret := r.clientOf(refreshToken)
	status, answer, err := r.post(ctx, r.logoutURL, url.Values{"client_id": {client}, "client_secret": {secret}, "refresh_token": {refreshToken}})
	if err != nil {
		return fmt.Errorf("end the session: %w", err)
	}
	if status == http.StatusNoContent || status == http.StatusOK {
		return nil
	}
	switch reason := realmError(answer); reason {
	case "invalid_grant":
		return nil
	case "invalid_client", "unauthorized_client":
		return fmt.Errorf("end the session: %w: status %d, %s", errClientRefused, status, reason)
	default:
		return fmt.Errorf("end the session: status %d, %q", status, reason)
	}
}

// exchangeCode trades the code of a sign-in of the staff for its tokens
// through the client of the staff, with the verifier of the PKCE of the
// sign-in and the address the realm sent the code to.
func (r *realmAdmin) exchangeCode(ctx context.Context, code, verifier string) (signedIn, string, error) {
	token, err := r.grant(ctx, url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {r.staffClient},
		"client_secret": {r.staffSecret},
		"code":          {code},
		"code_verifier": {verifier},
		"redirect_uri":  {r.staffRedirect},
	})
	if err != nil {
		return signedIn{}, "", fmt.Errorf("trade the code of the staff: %w", err)
	}
	if token.IDToken == "" {
		return token.signedIn, "", fmt.Errorf("trade the code of the staff: %w", errNoIDToken)
	}
	return token.signedIn, token.IDToken, nil
}

// clientOf is the client a refresh token was issued through, and its
// secret: the client of the staff when the azp of the token names it, else
// the client of the sign-in of the players. The azp is read without a check
// of the token, which the realm checks: a token whose azp lies is refused
// there, as invalid_grant.
func (r *realmAdmin) clientOf(refreshToken string) (string, string) {
	if parts := strings.Split(refreshToken, "."); len(parts) == 3 {
		var claims struct {
			AZP string `json:"azp"`
		}
		if payload, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil && json.Unmarshal(payload, &claims) == nil && claims.AZP == r.staffClient {
			return r.staffClient, r.staffSecret
		}
	}
	return r.signinClient, r.signinSecret
}

// grant sends a grant of a client of BFF to the token endpoint. The error
// of the realm decides the refusal: invalid_grant is the caller's,
// errWrongCredentials; invalid_client and unauthorized_client are BFF's,
// errClientRefused; any other answer is a failure.
func (r *realmAdmin) grant(ctx context.Context, form url.Values) (tokenAnswer, error) {
	status, answer, err := r.post(ctx, r.tokenURL, form)
	if err != nil {
		return tokenAnswer{}, err
	}
	if status != http.StatusOK {
		switch reason := realmError(answer); reason {
		case "invalid_grant":
			return tokenAnswer{}, errWrongCredentials
		case "invalid_client", "unauthorized_client":
			return tokenAnswer{}, fmt.Errorf("%w: status %d, %s", errClientRefused, status, reason)
		default:
			return tokenAnswer{}, fmt.Errorf("status %d, %q", status, reason)
		}
	}
	var token tokenAnswer
	if err := json.Unmarshal(answer, &token); err != nil || token.AccessToken == "" || token.RefreshToken == "" {
		return tokenAnswer{}, errors.New("no access_token and refresh_token in the answer")
	}
	if token.TokenType == "" {
		token.TokenType = "Bearer"
	}
	return token, nil
}

// removeLogin deletes the user of the id. A user the realm does not have is
// a user removed before: a repeat of DELETE /me after a failure ends here.
// A realm that is not there is a failure.
func (r *realmAdmin) removeLogin(ctx context.Context, loginID string) error {
	token, err := r.token(ctx)
	if err != nil {
		return err
	}
	return r.deleteUser(ctx, token, loginID)
}

// remove finds the user of the player by its user name and deletes it, when
// no id of it is recorded: a search the fine-grained permissions make slow,
// kept for a login whose id a failure left unrecorded. A user the realm does
// not have is a user removed before; a realm that is not there is a failure.
func (r *realmAdmin) remove(ctx context.Context, playerID string) error {
	token, err := r.token(ctx)
	if err != nil {
		return err
	}
	ids, err := r.userIDs(ctx, token, playerID)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := r.deleteUser(ctx, token, id); err != nil {
			return err
		}
	}
	return nil
}

// deleteUser deletes the user of the id: 204, or a 404 that names the user
// as missing, is success.
func (r *realmAdmin) deleteUser(ctx context.Context, token, id string) error {
	status, answer, _, err := r.admin(ctx, token, http.MethodDelete, r.adminURL+"/users/"+url.PathEscape(id), nil)
	if err != nil {
		return fmt.Errorf("remove the user from the realm: %w", err)
	}
	if status != http.StatusNoContent && (status != http.StatusNotFound || realmError(answer) != userNotFound) {
		return fmt.Errorf("remove the user from the realm: status %d, %q", status, realmError(answer))
	}
	return nil
}

// userIDs finds the users whose user name is the player_id: one, or none.
func (r *realmAdmin) userIDs(ctx context.Context, token, playerID string) ([]string, error) {
	query := url.Values{"username": {playerID}, "exact": {"true"}, "briefRepresentation": {"true"}}
	status, answer, _, err := r.admin(ctx, token, http.MethodGet, r.adminURL+"/users?"+query.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("find the user of the player: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("find the user of the player: status %d, %q", status, realmError(answer))
	}
	var users []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(answer, &users); err != nil {
		return nil, fmt.Errorf("find the user of the player: %w", err)
	}
	ids := make([]string, 0, len(users))
	for _, user := range users {
		ids = append(ids, user.ID)
	}
	return ids, nil
}

// realmError is the error an answer of the admin API names, empty without
// one.
func realmError(answer []byte) string {
	var body struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(answer, &body)
	return body.Error
}

// realmErrorMessage is the errorMessage an answer of the admin API names,
// empty without one: some of its 404s name their reason there.
func realmErrorMessage(answer []byte) string {
	var body struct {
		ErrorMessage string `json:"errorMessage"`
	}
	_ = json.Unmarshal(answer, &body)
	return body.ErrorMessage
}

// token is a token of the service account for the admin API.
func (r *realmAdmin) token(ctx context.Context) (string, error) {
	status, answer, err := r.post(ctx, r.tokenURL, url.Values{"grant_type": {"client_credentials"}, "client_id": {r.clientID}, "client_secret": {r.secret}})
	if err != nil {
		return "", fmt.Errorf("the token of the service account: %w", err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("the token of the service account: status %d", status)
	}
	var body struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(answer, &body); err != nil || body.AccessToken == "" {
		return "", errors.New("the token of the service account: no access_token in the answer")
	}
	return body.AccessToken, nil
}

// post sends a form to an endpoint of the realm, its token or its logout,
// within the deadline of a call. The error of the transport names the URL,
// never the form, which holds a secret, a password or a token.
func (r *realmAdmin) post(ctx context.Context, target string, form url.Values) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, answer, _, err := r.send(request)
	return status, answer, err
}

// admin sends one call of the admin API within the deadline of a call, with
// a JSON body when one is given, and returns its status, its body and its
// Location.
func (r *realmAdmin) admin(ctx context.Context, token, method, target string, body []byte) (int, []byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, nil, "", err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	return r.send(request)
}

// send sends the request and reads its answer. A call that runs out of its
// deadline fails the same way whether Keycloak was slow or every connection
// was busy, so the wait for a connection is timed apart.
func (r *realmAdmin) send(request *http.Request) (int, []byte, string, error) {
	wait := &connectionWait{observer: r.connectionWaits}
	request = request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{
		GetConn: func(string) { wait.begin() },
		GotConn: func(httptrace.GotConnInfo) { wait.end() },
	}))
	response, err := r.client.Do(request)
	// A call that got no connection waited until it gave up.
	wait.end()
	if err != nil {
		return 0, nil, "", err
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxRealmAnswerBytes))
	if err != nil {
		return 0, nil, "", err
	}
	return response.StatusCode, answer, response.Header.Get("Location"), nil
}

func (r *realmAdmin) close() {
	r.client.CloseIdleConnections()
}

// connectionWait times one call's wait for a connection, from the
// transport's first GetConn to GotConn or the call's end, whichever comes
// first. The trace may call it from other goroutines, and after the call.
type connectionWait struct {
	observer prometheus.Observer
	began    atomic.Int64
	once     sync.Once
}

func (w *connectionWait) begin() {
	w.began.CompareAndSwap(0, time.Now().UnixNano())
}

func (w *connectionWait) end() {
	began := w.began.Load()
	if began == 0 {
		return
	}
	w.once.Do(func() { w.observer.Observe(time.Since(time.Unix(0, began)).Seconds()) })
}
