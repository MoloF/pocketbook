// Package bad breaks two import boundaries on purpose: it lives under a
// directory internal/player and imports the bets of wallet-service, a part
// of another service, and the client of Redis, where personal data must
// never be. `make lint` runs the linter on it and fails unless depguard
// rejects the first by the rule player-own-internal-only and the second by
// the rule player-no-redis.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/redis/go-redis/v9"

	_ "github.com/MoloF/pocketbook/internal/wallet/betting"
)
