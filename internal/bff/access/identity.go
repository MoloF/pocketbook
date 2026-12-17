package access

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/google/uuid"
)

// Identity is who a request comes from, as its verified token says.
type Identity struct {
	// PlayerID is the token's sub: the user's id in Keycloak, which is the
	// player_id of the domain services.
	PlayerID string
	// BrandID is the id of the user's one organization; empty when the
	// token names none or more than one. Root's token has none, and the
	// transport sets the brand its request names.
	BrandID string
	Roles   []Role
	// Expires is the token's end, and so the end of the session a
	// realtime-service ticket is issued for.
	Expires time.Time
}

// Claims are the parts of a token BFF reads beyond the standard ones.
type Claims struct {
	RealmAccess struct {
		Roles []string `json:"roles"`
	} `json:"realm_access"`
	// Organization is what Keycloak's organization mapper writes with the
	// id added: each of the user's organizations by alias, its id under it.
	Organization json.RawMessage `json:"organization"`
}

// Identify returns who a verified token names: its subject, its brand, the
// roles BFF knows and its end.
func Identify(subject string, expires time.Time, c Claims) Identity {
	who := Identity{PlayerID: subject, BrandID: brandOf(c.Organization), Expires: expires}
	for _, name := range c.RealmAccess.Roles {
		if r, known := roleNamed(name); known {
			who.Roles = append(who.Roles, r)
		}
	}
	// Root acts in the brand its request names. A token with a brand of its
	// own, or with another role, would mix the two, so it loses root: a
	// player never reads bets across brands.
	if who.IsRoot() && (len(who.Roles) > 1 || hasOrganization(c.Organization)) {
		who.Roles = slices.DeleteFunc(who.Roles, func(r Role) bool { return r == RoleRoot })
	}
	return who
}

// hasOrganization reports whether the claim names any organization. A claim
// of a shape BFF does not know counts as one.
func hasOrganization(claim json.RawMessage) bool {
	if len(claim) == 0 {
		return false
	}
	var organizations map[string]json.RawMessage
	return json.Unmarshal(claim, &organizations) != nil || len(organizations) > 0
}

// brandOf returns the organization's id when the claim names exactly one,
// with an id that is a UUID, as the domain services take it; else "".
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
