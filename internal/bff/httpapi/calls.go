package httpapi

import "slices"

// Calls is how many calls a route makes one after another at the most, each
// to its own deadline.
type Calls struct {
	Route                   string
	Redis, Player, Keycloak int
}

// keycloakRoutes are the routes that call Keycloak, with their calls.
// DELETE /me makes fewer than the sign-up.
//
// POST /signup: its address's limit in Redis; the token and the brand's
// organization in Keycloak; Register, RecordLogin and FinishRegistration in
// player-service; and in Keycloak between them the token, the user, for a
// user whose id was not recorded its search and password, and the
// membership. That is 7 calls of Keycloak, and 8 in one rare recovery: a
// recorded user the realm no longer has is made anew, answered 409 because
// the realm has another user of its name, then searched, given the password
// and made a member. The budget stays 7: when every call takes its whole
// timeout, the request's deadline cuts the last one, the client gets 503
// SIGNUP_NOT_FINISHED, and its repeat with the same Idempotency-Key finishes
// the sign-up, since the found id is recorded before the membership.
//
// POST /signin and POST /session: the address's limit, the player's lock
// and its count of failures in Redis, FindPlayer, and one sign-in. POST
// /session/refresh and DELETE /session: the address's limit and one grant or
// logout; GET /staff/callback one logout more, of a sign-in it refuses.
var keycloakRoutes = [...]Calls{
	{Route: "POST /signup", Redis: 1, Player: 3, Keycloak: 7},
	{Route: "POST /signin", Redis: 3, Player: 1, Keycloak: 1},
	{Route: "POST /session", Redis: 3, Player: 1, Keycloak: 1},
	{Route: "POST /session/refresh", Redis: 1, Keycloak: 1},
	{Route: "DELETE /session", Redis: 1, Keycloak: 1},
	{Route: "GET /staff/callback", Redis: 1, Keycloak: 2},
}

// KeycloakRoutes returns the routes that call Keycloak, with their calls:
// the service checks that each chain ends within a request's deadline.
func KeycloakRoutes() []Calls {
	return slices.Clone(keycloakRoutes[:])
}
