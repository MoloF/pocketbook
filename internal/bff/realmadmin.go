package bff

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
)

// accounts are the logins of the players in the realm. Keycloak keeps for a
// player an opaque login and nothing personal: the user name is the
// player_id, with the password, the role and the brand, and no email and no
// name (PR-100303). The email lives in player-service, encrypted.
type accounts interface {
	// brandExists tells whether the realm has the organization of the
	// brand.
	brandExists(ctx context.Context, brandID string) (bool, error)
	// create makes the login of a player of the brand. A login made before
	// by a sign-up that did not finish takes the password of this one; a
	// login that cannot be made a member of its brand stays, and a repeat
	// of the sign-up with the same Idempotency-Key makes it a member.
	create(ctx context.Context, playerID, password, brandID string) error
	// signIn signs the player in by its player_id; errWrongCredentials when
	// the realm refuses the password or knows no such login,
	// errClientRefused when it refuses the client of BFF.
	signIn(ctx context.Context, playerID, password string) (signedIn, error)
	// refresh renews the tokens of a player by its refresh token;
	// errWrongCredentials for a refresh token the realm does not take.
	refresh(ctx context.Context, refreshToken string) (signedIn, error)
	// remove removes the login of the player; one that is gone already is
	// no error.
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

// errWrongCredentials is the refusal of a grant by the realm, invalid_grant:
// a wrong password, no such login, or a refresh token it does not take.
var errWrongCredentials = errors.New("the realm refused the credentials")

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
// tokens through the confidential client pocketbook-bff-signin. Each call of the admin API asks
// for a token by the client credentials first: a sign-up and an erasure are
// rare, and a token kept between them would be one more secret in memory.
// Two connections at the most, each call within its deadline.
type realmAdmin struct {
	adminURL     string
	tokenURL     string
	clientID     string
	secret       string
	signinClient string
	signinSecret string
	timeout      time.Duration
	client       *http.Client
}

func newRealmAdmin(cfg Config) *realmAdmin {
	return &realmAdmin{
		adminURL:     strings.TrimSuffix(cfg.KeycloakAdminURL, "/"),
		tokenURL:     cfg.KeycloakTokenURL,
		clientID:     cfg.KeycloakAdminClient,
		secret:       cfg.KeycloakAdminSecret,
		signinClient: cfg.KeycloakSigninClient,
		signinSecret: cfg.KeycloakSigninSecret,
		timeout:      cfg.KeycloakTimeout,
		client: &http.Client{Transport: &http.Transport{
			MaxConnsPerHost:     2,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     time.Minute,
		}},
	}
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

// create makes the user of the player: its user name the player_id, its
// password, the group of players and the membership of its brand, which the
// token names. Nothing else: no email, no name, no attribute.
//
// A user name the realm has already is the login of a sign-up of this player
// that did not finish, which only a repeat with its Idempotency-Key reaches
// (player-service): the login takes the password of the repeat. A membership
// that fails is an error and the login stays: it cannot sign in, because
// player-service finds the player by its email only once the registration
// is finished, and the repeat finishes it. It is never removed here: a
// parallel repeat of the same sign-up may have made it and finished the
// registration with it (round 4 of T-0015).
func (r *realmAdmin) create(ctx context.Context, playerID, password, brandID string) error {
	token, err := r.token(ctx)
	if err != nil {
		return err
	}
	user, err := json.Marshal(map[string]any{
		"username": playerID,
		"enabled":  true,
		"groups":   []string{playersGroup},
		"credentials": []map[string]any{
			{"type": "password", "value": password, "temporary": false},
		},
	})
	if err != nil {
		return err
	}
	status, answer, location, err := r.admin(ctx, token, http.MethodPost, r.adminURL+"/users", user)
	var id string
	switch {
	case err != nil:
		return fmt.Errorf("make the user of the player: %w", err)
	case status == http.StatusCreated && location != "":
		id = path.Base(location)
	case status == http.StatusConflict:
		if id, err = r.setPassword(ctx, token, playerID, password); err != nil {
			return err
		}
	default:
		return fmt.Errorf("make the user of the player: status %d, %q", status, realmError(answer))
	}
	member, err := json.Marshal(id)
	if err != nil {
		return err
	}
	status, answer, _, err = r.admin(ctx, token, http.MethodPost, r.adminURL+"/organizations/"+url.PathEscape(brandID)+"/members", member)
	if err != nil {
		return fmt.Errorf("make the player a member of its brand: %w", err)
	}
	if status != http.StatusCreated && status != http.StatusConflict {
		return fmt.Errorf("make the player a member of its brand: status %d, %q", status, realmError(answer))
	}
	return nil
}

// setPassword gives the user of the player, made by a sign-up that did not
// finish, the password of the repeat, and returns its id.
func (r *realmAdmin) setPassword(ctx context.Context, token, playerID, password string) (string, error) {
	ids, err := r.userIDs(ctx, token, playerID)
	if err != nil {
		return "", err
	}
	if len(ids) != 1 {
		return "", fmt.Errorf("the user of the player: the realm has %d users of its name", len(ids))
	}
	credential, err := json.Marshal(map[string]any{"type": "password", "value": password, "temporary": false})
	if err != nil {
		return "", err
	}
	status, answer, _, err := r.admin(ctx, token, http.MethodPut, r.adminURL+"/users/"+url.PathEscape(ids[0])+"/reset-password", credential)
	if err != nil {
		return "", fmt.Errorf("set the password of the user of the player: %w", err)
	}
	if status != http.StatusNoContent {
		return "", fmt.Errorf("set the password of the user of the player: status %d, %q", status, realmError(answer))
	}
	return ids[0], nil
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
	return token, nil
}

// refresh asks the realm for new tokens by a refresh token, through the
// client of the sign-in that issued it.
func (r *realmAdmin) refresh(ctx context.Context, refreshToken string) (signedIn, error) {
	token, err := r.grant(ctx, url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {r.signinClient},
		"client_secret": {r.signinSecret},
		"refresh_token": {refreshToken},
	})
	if err != nil {
		return signedIn{}, fmt.Errorf("renew the tokens of the player: %w", err)
	}
	return token, nil
}

// grant sends a grant of the client of the sign-in to the token endpoint.
// The error of the realm decides the refusal: invalid_grant is the player's,
// errWrongCredentials; invalid_client and unauthorized_client are BFF's,
// errClientRefused; any other answer is a failure.
func (r *realmAdmin) grant(ctx context.Context, form url.Values) (signedIn, error) {
	status, answer, err := r.post(ctx, form)
	if err != nil {
		return signedIn{}, err
	}
	if status != http.StatusOK {
		switch reason := realmError(answer); reason {
		case "invalid_grant":
			return signedIn{}, errWrongCredentials
		case "invalid_client", "unauthorized_client":
			return signedIn{}, fmt.Errorf("%w: status %d, %s", errClientRefused, status, reason)
		default:
			return signedIn{}, fmt.Errorf("status %d, %q", status, reason)
		}
	}
	var token signedIn
	if err := json.Unmarshal(answer, &token); err != nil || token.AccessToken == "" || token.RefreshToken == "" {
		return signedIn{}, errors.New("no access_token and refresh_token in the answer")
	}
	if token.TokenType == "" {
		token.TokenType = "Bearer"
	}
	return token, nil
}

// remove finds the user of the player by its user name and deletes it. A
// user the realm does not have is a user removed before: a repeat of DELETE
// /me after a failure ends here. A realm that is not there is a failure.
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
		status, answer, _, err := r.admin(ctx, token, http.MethodDelete, r.adminURL+"/users/"+url.PathEscape(id), nil)
		if err != nil {
			return fmt.Errorf("remove the user from the realm: %w", err)
		}
		if status != http.StatusNoContent && (status != http.StatusNotFound || realmError(answer) != userNotFound) {
			return fmt.Errorf("remove the user from the realm: status %d, %q", status, realmError(answer))
		}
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
	status, answer, err := r.post(ctx, url.Values{"grant_type": {"client_credentials"}, "client_id": {r.clientID}, "client_secret": {r.secret}})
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

// post sends a form to the token endpoint within the deadline of a call.
// The error of the transport names the URL, never the form, which holds a
// secret or a password.
func (r *realmAdmin) post(ctx context.Context, form url.Values) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.tokenURL, strings.NewReader(form.Encode()))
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

// send sends the request and reads its answer.
func (r *realmAdmin) send(request *http.Request) (int, []byte, string, error) {
	response, err := r.client.Do(request)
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
