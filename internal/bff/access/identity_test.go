package access

import (
	"encoding/json"
	"slices"
	"testing"
	"time"
)

const (
	brandA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	brandB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

func claims(organization string, roles ...string) Claims {
	var c Claims
	c.RealmAccess.Roles = roles
	if organization != "" {
		c.Organization = json.RawMessage(organization)
	}
	return c
}

// A token's brand is its one organization with a UUID id; its roles are the
// realm roles BFF knows; and root is root only alone and without a brand.
func TestIdentify(t *testing.T) {
	ofA := `{"brand-a":{"id":"` + brandA + `"}}`
	tests := []struct {
		name      string
		claims    Claims
		wantBrand string
		wantRoles []Role
	}{
		{name: "a player of one brand", claims: claims(ofA, "player"), wantBrand: brandA, wantRoles: []Role{RolePlayer}},
		{name: "two brands", claims: claims(`{"brand-a":{"id":"`+brandA+`"},"brand-b":{"id":"`+brandB+`"}}`, "player"), wantRoles: []Role{RolePlayer}},
		{name: "a brand whose id is no UUID", claims: claims(`{"brand-a":{"id":"brand-a"}}`, "finance"), wantRoles: []Role{RoleFinance}},
		{name: "roles BFF does not know", claims: claims(ofA, "offline_access", "admin", "uma_authorization"), wantBrand: brandA, wantRoles: []Role{RoleAdmin}},
		{name: "root alone", claims: claims("", "root"), wantRoles: []Role{RoleRoot}},
		{name: "root in a brand", claims: claims(ofA, "root"), wantBrand: brandA},
		{name: "root with an empty organization claim", claims: claims(`{}`, "root"), wantRoles: []Role{RoleRoot}},
		{name: "root in a claim of another shape", claims: claims(`["brand-a"]`, "root")},
		{name: "root and a player", claims: claims("", "root", "player"), wantRoles: []Role{RolePlayer}},
	}
	expires := time.Now().Add(5 * time.Minute)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			who := Identify("the-subject", expires, tt.claims)
			if who.PlayerID != "the-subject" || !who.Expires.Equal(expires) {
				t.Errorf("Identify names %q until %s, want the token's subject and end", who.PlayerID, who.Expires)
			}
			if who.BrandID != tt.wantBrand || !slices.Equal(who.Roles, tt.wantRoles) {
				t.Errorf("Identify = brand %q, roles %v; want %q, %v", who.BrandID, who.Roles, tt.wantBrand, tt.wantRoles)
			}
		})
	}
}

// A role reaches an operation only in a brand, root alone without one; any
// valid token reads the catalog and its session.
func TestMay(t *testing.T) {
	tests := []struct {
		name string
		who  Identity
		op   Operation
		want bool
	}{
		{name: "a player bets in its brand", who: Identity{BrandID: brandA, Roles: []Role{RolePlayer}}, op: OpPlaceBet, want: true},
		{name: "a player without a brand", who: Identity{Roles: []Role{RolePlayer}}, op: OpPlaceBet},
		{name: "support voids", who: Identity{BrandID: brandA, Roles: []Role{RoleSupport}}, op: OpVoidBet},
		{name: "root voids in no brand of its token", who: Identity{Roles: []Role{RoleRoot}}, op: OpVoidBet, want: true},
		{name: "root bets", who: Identity{Roles: []Role{RoleRoot}}, op: OpPlaceBet},
		{name: "no role reads the catalog", who: Identity{}, op: OpReadCatalog, want: true},
		{name: "no role reads its session", who: Identity{}, op: OpReadSession, want: true},
		{name: "an operation with no row", who: Identity{BrandID: brandA, Roles: []Role{RoleAdmin, RoleRoot}}, op: "an unknown operation"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.who.May(tt.op); got != tt.want {
				t.Errorf("May(%q) = %v, want %v", tt.op, got, tt.want)
			}
		})
	}
}
