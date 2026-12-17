package bff

import "slices"

// role is a realm role of Keycloak that BFF knows.
type role string

const (
	rolePlayer  role = "player"
	roleSupport role = "support"
	roleFinance role = "finance"
	roleAdmin   role = "admin"
	// roleRoot is the staff of every brand: each request names its brand.
	roleRoot role = "root"
)

func roleNamed(name string) (role, bool) {
	r := role(name)
	return r, slices.Contains([]role{rolePlayer, roleSupport, roleFinance, roleAdmin, roleRoot}, r)
}

// operation is what a route does, as the table of rights names it.
type operation string

const (
	opReadCatalog operation = "read the catalog"
	opPlaceBet    operation = "place a bet"
	opReadBets    operation = "read bets"
	opReadBalance operation = "read the balance"
	opDeposit     operation = "deposit"
	opIssueTicket operation = "issue a ticket"
	opVoidBet     operation = "void a bet"
	opReadProfile operation = "read the profile"
	opErase       operation = "erase the player"
	opSetLimits   operation = "set the limits"
	opSubmitKyc   operation = "submit KYC"
	opReadSession operation = "read the session"
	opSettleBet   operation = "settle a bet by hand"
	opReadEntries operation = "read the entries"
	opReadPlayers operation = "read the players"
	opReadBrand   operation = "read the brand"
	opEditBrand   operation = "edit the brand"
	opListBrands  operation = "list the brands"
)

// right is who may do an operation.
type right struct {
	// anyToken: every valid token may, whatever its roles and brand.
	anyToken bool
	// roles may, in the brand of the token; root in the brand its request
	// names.
	roles []role
	// acrossBrands: the operation is in no brand, and root names none.
	acrossBrands bool
}

// inNamedBrand reports whether root does the operation in a brand its
// request names: the other tokens may not name one there.
func (r right) inNamedBrand() bool {
	return !r.acrossBrands && slices.Contains(r.roles, roleRoot)
}

// rights is the table "role -> operations" of MEC-BFF, for the routes of
// RM-0007, the void of RM-0009, the profile of RM-0010, the session of the
// browser and the back-office of stage 11. A role that is not in the row of an operation is
// answered 403. The routes without a token are not in this table.
var rights = map[operation]right{
	opReadCatalog: {anyToken: true},
	opPlaceBet:    {roles: []role{rolePlayer}},
	// A player reads its own bets, the staff any bet of its brand
	// (DEC-100173): finance and admin open the bet they void.
	opReadBets:    {roles: []role{rolePlayer, roleSupport, roleFinance, roleAdmin, roleRoot}},
	opReadBalance: {roles: []role{rolePlayer}},
	opDeposit:     {roles: []role{rolePlayer}},
	opIssueTicket: {roles: []role{rolePlayer}},
	// Staff returns a bet of its brand; a player never voids one.
	opVoidBet: {roles: []role{roleFinance, roleAdmin, roleRoot}},
	// A player and its own profile only: the player is the one of the
	// token, and staff has no route to a profile. The sign-up and the
	// sign-in take no token and are not in this table.
	opReadProfile: {roles: []role{rolePlayer}},
	opErase:       {roles: []role{rolePlayer}},
	opSetLimits:   {roles: []role{rolePlayer}},
	opSubmitKyc:   {roles: []role{rolePlayer}},
	// Who the token is, for the page that cannot read it (DEC-100173):
	// every valid token, a player's or the staff's.
	opReadSession: {anyToken: true},
	// The back-office of stage 11 (DEC-100168, DEC-100169, DEC-100173):
	// every member of staff reads its brand, its bets, their entries and
	// its players; finance and admin settle by hand, as they void; admin
	// alone edits the brand. A player reads the entries of its own bets.
	opSettleBet:   {roles: []role{roleFinance, roleAdmin, roleRoot}},
	opReadEntries: {roles: []role{rolePlayer, roleSupport, roleFinance, roleAdmin, roleRoot}},
	opReadPlayers: {roles: []role{roleSupport, roleFinance, roleAdmin, roleRoot}},
	opReadBrand:   {roles: []role{roleSupport, roleFinance, roleAdmin, roleRoot}},
	opEditBrand:   {roles: []role{roleAdmin, roleRoot}},
	// Root does everything the staff does, in every brand, and picks the
	// brand from this list. It does nothing a player does.
	opListBrands: {roles: []role{roleRoot}, acrossBrands: true},
}

// allowed reports whether who may do op. Only root may have no brand: its
// token has none, and its request names one.
func allowed(who identity, op operation) bool {
	r := rights[op]
	if r.anyToken {
		return true
	}
	if who.brandID == "" && !isRoot(who) {
		return false
	}
	for _, have := range who.roles {
		if slices.Contains(r.roles, have) {
			return true
		}
	}
	return false
}

// readsOwnOnly reports whether who reads only its own bets: a player does,
// even when it has a role of staff as well.
func readsOwnOnly(who identity) bool {
	return slices.Contains(who.roles, rolePlayer)
}

// staffRole is the strongest role of the staff who has: root, admin,
// finance or support, empty for none. The journal of player-service names
// it.
func staffRole(who identity) role {
	for _, r := range []role{roleRoot, roleAdmin, roleFinance, roleSupport} {
		if slices.Contains(who.roles, r) {
			return r
		}
	}
	return ""
}

// isStaff reports whether who has a role of the staff: support, finance,
// admin or root. Only the staff signs in to the back-office.
func isStaff(who identity) bool {
	return staffRole(who) != ""
}

// isRoot reports whether who is root. The token rule makes root its only
// role (authenticate).
func isRoot(who identity) bool {
	return slices.Contains(who.roles, roleRoot)
}
