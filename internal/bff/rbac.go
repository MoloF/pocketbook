package bff

import "slices"

// role is a realm role of Keycloak that BFF knows.
type role string

const (
	rolePlayer  role = "player"
	roleSupport role = "support"
	roleFinance role = "finance"
	roleAdmin   role = "admin"
)

func roleNamed(name string) (role, bool) {
	r := role(name)
	return r, slices.Contains([]role{rolePlayer, roleSupport, roleFinance, roleAdmin}, r)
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
)

// right is who may do an operation.
type right struct {
	// anyToken: every valid token may, whatever its roles and brand.
	anyToken bool
	// roles may, and only with the brand of the token.
	roles []role
}

// rights is the table "role -> operations" of MEC-BFF, for the routes of
// RM-0007, the void of RM-0009 and the profile of RM-0010. A role that is not in the row of an
// operation is answered 403.
var rights = map[operation]right{
	opReadCatalog: {anyToken: true},
	opPlaceBet:    {roles: []role{rolePlayer}},
	// A player reads its own bets, support any bet of its brand.
	opReadBets:    {roles: []role{rolePlayer, roleSupport}},
	opReadBalance: {roles: []role{rolePlayer}},
	opDeposit:     {roles: []role{rolePlayer}},
	opIssueTicket: {roles: []role{rolePlayer}},
	// Staff returns a bet of its brand; a player never voids one.
	opVoidBet: {roles: []role{roleFinance, roleAdmin}},
	// A player and its own profile only: the player is the one of the
	// token, and staff has no route to a profile. The sign-up and the
	// sign-in take no token and are not in this table.
	opReadProfile: {roles: []role{rolePlayer}},
	opErase:       {roles: []role{rolePlayer}},
	opSetLimits:   {roles: []role{rolePlayer}},
	opSubmitKyc:   {roles: []role{rolePlayer}},
}

// allowed reports whether who may do op.
func allowed(who identity, op operation) bool {
	r := rights[op]
	if r.anyToken {
		return true
	}
	if who.brandID == "" {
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
