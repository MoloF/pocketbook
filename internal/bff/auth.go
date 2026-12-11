package bff

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/google/uuid"
)

// identity is who a request comes from, as its token says.
type identity struct {
	// playerID is the sub of the token: the id of the user in Keycloak,
	// which is the player_id of the domain services.
	playerID string
	// brandID is the id of the one organization of the user, its brand;
	// empty when the token names none or more than one.
	brandID string
	roles   []role
	// expires is the end of the token: the end of the session a ticket of
	// realtime-service is issued for.
	expires time.Time
}

// claims are the parts of the token BFF reads beyond the standard ones.
type claims struct {
	RealmAccess struct {
		Roles []string `json:"roles"`
	} `json:"realm_access"`
	// Organization is what the organization mapper of Keycloak writes when
	// it adds the id: the alias of every organization of the user with the
	// id under it.
	Organization json.RawMessage `json:"organization"`
}

// authenticator checks the token of a request: its signature by the keys
// held in memory, its issuer, its audience and its expiry.
type authenticator struct {
	verifier *oidc.IDTokenVerifier
}

// newAuthenticator returns an authenticator of the tokens of issuer for
// audience, signed with a key of keys. now is the clock the expiry is
// judged by.
func newAuthenticator(issuer, audience string, keys oidc.KeySet, now func() time.Time) *authenticator {
	return &authenticator{verifier: oidc.NewVerifier(issuer, keys, &oidc.Config{
		ClientID:             audience,
		SupportedSigningAlgs: []string{oidc.RS256},
		Now:                  now,
	})}
}

// errNoToken is a request without a bearer token, errNoSubject a token
// that names no user: the player of every request is its subject, and the
// limit of requests counts by it.
var (
	errNoToken   = errors.New("no bearer token")
	errNoSubject = errors.New("the token names no subject")
)

// authenticate returns who the request comes from, or an error when it has
// no token or one BFF does not take. The error never quotes the token.
func (a *authenticator) authenticate(ctx context.Context, r *http.Request) (identity, error) {
	raw, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !found || raw == "" {
		return identity{}, errNoToken
	}
	token, err := a.verifier.Verify(ctx, raw)
	if err != nil {
		return identity{}, err
	}
	if token.Subject == "" {
		return identity{}, errNoSubject
	}
	var c claims
	if err := token.Claims(&c); err != nil {
		return identity{}, err
	}
	who := identity{playerID: token.Subject, brandID: brandOf(c.Organization), expires: token.Expiry}
	for _, name := range c.RealmAccess.Roles {
		if r, known := roleNamed(name); known {
			who.roles = append(who.roles, r)
		}
	}
	return who, nil
}

// brandOf returns the id of the organization when the claim names exactly
// one, with an id that is a UUID, as the domain services take it; else "".
func brandOf(claim json.RawMessage) string {
	var organizations map[string]struct {
		ID string `json:"id"`
	}
	if len(claim) == 0 || json.Unmarshal(claim, &organizations) != nil || len(organizations) != 1 {
		return ""
	}
	for _, organization := range organizations {
		if _, err := uuid.Parse(organization.ID); err == nil {
			return organization.ID
		}
	}
	return ""
}
