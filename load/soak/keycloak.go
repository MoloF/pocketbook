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
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"
)

// The realm of the stand and its clients (deploy/compose/keycloak): the
// harness makes the brand and the users of a run with the service account
// pocketbook-load, and they sign in through pocketbook-dev, as a player of
// the stand does.
const (
	realmName      = "pocketbook"
	loadClient     = "pocketbook-load"
	signInClient   = "pocketbook-dev"
	playersGroup   = "/players"
	supportsGroup  = "/supports"
	financesGroup  = "/finances"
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
	baseURL string // http://localhost:8080
	secret  string // of pocketbook-load
	client  *http.Client

	// brand is the id of the organization of the run.
	brand string
	// users are the ids of the users the run made, to be removed.
	users []string

	mu     sync.Mutex
	tokens map[string]*session // by the id of the user
}

// session is the token of a user and what renews it.
type session struct {
	username, password string
	access, refresh    string
	expires            time.Time
}

func newRealm(baseURL, secret string, client *http.Client) *realm {
	return &realm{baseURL: strings.TrimSuffix(baseURL, "/"), secret: secret, client: client, tokens: map[string]*session{}}
}

// tokenAnswer is the answer of the token endpoint.
type tokenAnswer struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int    `json:"expires_in"`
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
	response, err := r.client.Do(request)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path.Base(request.URL.Path), err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return err
	}
	if response.StatusCode != want {
		return fmt.Errorf("%s %s: status %d, want %d", method, path.Base(request.URL.Path), response.StatusCode, want)
	}
	if into != nil {
		return json.Unmarshal(answer, into)
	}
	return nil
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

// open makes the organization of the run and its users: players in the
// group of players and supports in the group of support, every one a member
// of the organization, and signs each of them in. It returns their ids, in
// the order of the groups given.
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
		for i := range group.count {
			username := fmt.Sprintf("%s-%s-%d", name, group.prefix, i)
			password, err := newPassword()
			if err != nil {
				return nil, err
			}
			id, err := r.create(ctx, bearer, "users", map[string]any{
				"username": username, "enabled": true, "emailVerified": true,
				// The user profile of the realm wants a name and an email;
				// they are made up, and no token carries them.
				"email": username + "@" + name + ".test", "firstName": "Load", "lastName": username,
				"groups":      []string{group.path},
				"credentials": []map[string]any{{"type": "password", "value": password, "temporary": false}},
			})
			if err != nil {
				return nil, fmt.Errorf("a user of the run: %w", err)
			}
			r.users = append(r.users, id)
			member, err := json.Marshal(id)
			if err != nil {
				return nil, err
			}
			err = r.call(ctx, http.MethodPost, r.baseURL+"/admin/realms/"+realmName+"/organizations/"+r.brand+"/members", bearer,
				"application/json", bytes.NewReader(member), http.StatusCreated, nil)
			if err != nil {
				return nil, fmt.Errorf("a member of the organization of the run: %w", err)
			}
			if err := r.signIn(ctx, id, username, password); err != nil {
				return nil, err
			}
			ids[g] = append(ids[g], id)
		}
	}
	return ids, nil
}

// userGroup is a kind of user a run makes: how many, the group of the realm
// that gives them their role, and what their names say.
type userGroup struct {
	count  int
	path   string
	prefix string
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

// signIn signs the user in with its password through the client of the
// stand and keeps its token.
func (r *realm) signIn(ctx context.Context, id, username, password string) error {
	answer, err := r.token(ctx, url.Values{"grant_type": {"password"}, "client_id": {signInClient}, "username": {username}, "password": {password}})
	if err != nil {
		return fmt.Errorf("sign a user of the run in: %w", err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens[id] = &session{
		username: username, password: password,
		access: answer.AccessToken, refresh: answer.RefreshToken,
		expires: time.Now().Add(time.Duration(answer.ExpiresIn) * time.Second),
	}
	return nil
}

// credentials returns the user name and the password of a user of the run.
func (r *realm) credentials(id string) (string, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.tokens[id]
	if s == nil {
		return "", ""
	}
	return s.username, s.password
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
// token, until ctx is done. A token that cannot be renewed is kept: its
// requests get 401, which the run counts as errors.
func (r *realm) renew(ctx context.Context, failed func(error)) {
	ticker := time.NewTicker(renewEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		r.mu.Lock()
		due := map[string]string{}
		for id, s := range r.tokens {
			if time.Until(s.expires) < renewBefore {
				due[id] = s.refresh
			}
		}
		r.mu.Unlock()
		for id, refresh := range due {
			answer, err := r.token(ctx, url.Values{"grant_type": {"refresh_token"}, "client_id": {signInClient}, "refresh_token": {refresh}})
			if err != nil {
				if ctx.Err() == nil {
					failed(fmt.Errorf("renew a token of the run: %w", err))
				}
				continue
			}
			r.mu.Lock()
			s := r.tokens[id]
			s.access, s.refresh = answer.AccessToken, answer.RefreshToken
			s.expires = time.Now().Add(time.Duration(answer.ExpiresIn) * time.Second)
			r.mu.Unlock()
		}
	}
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
