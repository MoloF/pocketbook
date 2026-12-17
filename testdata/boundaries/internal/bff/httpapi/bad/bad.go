// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/bff/httpapi, the HTTP transport of BFF, and imports
// the client of Redis, which the transport reaches only through the catalog
// reader and the counters. `make lint` runs the linter on it and fails
// unless depguard rejects the import by the rule bff-transport-no-redis.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/redis/go-redis/v9"
)
