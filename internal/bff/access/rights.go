// Package access is BFF's domain: who a verified token names and what each
// role may do there. It holds the table of rights, the roles of the realm BFF
// knows and the rule that makes a token root. It is the domain layer: it
// reads no request, checks no signature and reaches no network; the HTTP
// transport hands it the claims of a token it has verified.
//
// The rules are written in MEC-BFF and MEC-BFF-REST.
package access

import "slices"

// Role is a realm role of Keycloak that BFF knows.
type Role string

// The roles BFF knows; a token's other roles are dropped when it is read.
const (
	RolePlayer  Role = "player"
	RoleSupport Role = "support"
	RoleFinance Role = "finance"
	RoleAdmin   Role = "admin"
	// RoleRoot is the staff of every brand: each request names its brand.
	RoleRoot Role = "root"
)

func roleNamed(name string) (Role, bool) {
	r := Role(name)
	return r, slices.Contains([]Role{RolePlayer, RoleSupport, RoleFinance, RoleAdmin, RoleRoot}, r)
}

// Operation is what a route does, as the table of rights names it.
type Operation string

// The operations of the routes that take a token.
const (
	OpReadCatalog Operation = "read the catalog"
	OpPlaceBet    Operation = "place a bet"
	OpReadBets    Operation = "read bets"
	OpReadBalance Operation = "read the balance"
	OpDeposit     Operation = "deposit"
	OpIssueTicket Operation = "issue a ticket"
	OpVoidBet     Operation = "void a bet"
	OpReadProfile Operation = "read the profile"
	OpErase       Operation = "erase the player"
	OpSetLimits   Operation = "set the limits"
	OpSubmitKyc   Operation = "submit KYC"
	OpReadSession Operation = "read the session"
	OpSettleBet   Operation = "settle a bet by hand"
	OpReadEntries Operation = "read the entries"
	OpReadPlayers Operation = "read the players"
	OpReadBrand   Operation = "read the brand"
	OpEditBrand   Operation = "edit the brand"
	OpListBrands  Operation = "list the brands"
)

type right struct {
	// anyToken: every valid token may, whatever its roles and brand.
	anyToken bool
	// roles may, in the token's brand; root in the brand its request names.
	roles []Role
	// acrossBrands: the operation is in no brand, and root names none.
	acrossBrands bool
}

// rights maps each operation to the roles that may perform it. A role
// missing from an operation's row is answered 403. The routes without a
// token have no row.
var rights = map[Operation]right{
	OpReadCatalog: {anyToken: true},
	OpPlaceBet:    {roles: []Role{RolePlayer}},
	// A player reads its own bets, the staff any bet of its brand: finance
	// and admin open the bet they void.
	OpReadBets:    {roles: []Role{RolePlayer, RoleSupport, RoleFinance, RoleAdmin, RoleRoot}},
	OpReadBalance: {roles: []Role{RolePlayer}},
	OpDeposit:     {roles: []Role{RolePlayer}},
	OpIssueTicket: {roles: []Role{RolePlayer}},
	OpVoidBet:     {roles: []Role{RoleFinance, RoleAdmin, RoleRoot}},
	// A profile is the token's own player's: the staff has no route to one.
	OpReadProfile: {roles: []Role{RolePlayer}},
	OpErase:       {roles: []Role{RolePlayer}},
	OpSetLimits:   {roles: []Role{RolePlayer}},
	OpSubmitKyc:   {roles: []Role{RolePlayer}},
	// Who the token is, for a page that cannot read it.
	OpReadSession: {anyToken: true},
	// The back-office: every member of the staff reads its brand, its bets,
	// their entries and its players; finance and admin settle by hand, as
	// they void; admin alone edits the brand. A player reads the entries of
	// its own bets.
	OpSettleBet:   {roles: []Role{RoleFinance, RoleAdmin, RoleRoot}},
	OpReadEntries: {roles: []Role{RolePlayer, RoleSupport, RoleFinance, RoleAdmin, RoleRoot}},
	OpReadPlayers: {roles: []Role{RoleSupport, RoleFinance, RoleAdmin, RoleRoot}},
	OpReadBrand:   {roles: []Role{RoleSupport, RoleFinance, RoleAdmin, RoleRoot}},
	OpEditBrand:   {roles: []Role{RoleAdmin, RoleRoot}},
	// Root does what the staff does, in every brand, and picks the brand
	// from this list. It does nothing a player does.
	OpListBrands: {roles: []Role{RoleRoot}, acrossBrands: true},
}

// InNamedBrand reports whether root does op in a brand its request names;
// any other token may not name a brand there.
func InNamedBrand(op Operation) bool {
	r := rights[op]
	return !r.acrossBrands && slices.Contains(r.roles, RoleRoot)
}

// May reports whether who may do op. Only root may have no brand: its token
// has none, and its request names one.
func (who Identity) May(op Operation) bool {
	r := rights[op]
	if r.anyToken {
		return true
	}
	if who.BrandID == "" && !who.IsRoot() {
		return false
	}
	for _, have := range who.Roles {
		if slices.Contains(r.roles, have) {
			return true
		}
	}
	return false
}

// ReadsOwnOnly reports whether who reads only its own bets: a player does,
// even with a staff role beside it.
func (who Identity) ReadsOwnOnly() bool {
	return slices.Contains(who.Roles, RolePlayer)
}

// StaffRole is who's strongest staff role: root, admin, finance or support,
// empty for none. player-service's journal names it.
func (who Identity) StaffRole() Role {
	for _, r := range []Role{RoleRoot, RoleAdmin, RoleFinance, RoleSupport} {
		if slices.Contains(who.Roles, r) {
			return r
		}
	}
	return ""
}

// IsStaff reports whether who has a staff role. Only the staff signs in to
// the back-office.
func (who Identity) IsStaff() bool {
	return who.StaffRole() != ""
}

// IsRoot reports whether who is root. Identify leaves root as a token's
// only role.
func (who Identity) IsRoot() bool {
	return slices.Contains(who.Roles, RoleRoot)
}
