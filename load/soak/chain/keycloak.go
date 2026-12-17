package chain

// RealmName is the realm of the stand, whose clients
// deploy/compose/keycloak holds. The harness makes a run's brand and some of
// its users with the service account pocketbook-load. The staff sign in
// through pocketbook-dev, which denies a player; the players sign in through
// POST /signin of BFF and renew their tokens through POST /token/refresh —
// all but the strangers, who never register and so cannot sign in by an
// email: for them the harness uses pocketbook-bff-signin, BFF's own client,
// the one client that still grants a player a token by its password.
const RealmName = "pocketbook"
