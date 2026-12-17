// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/bff/access, the domain of BFF, and imports the clients
// of gRPC, HTTP and Redis. `make lint` runs the linter on it and fails unless
// depguard rejects every one of them by the rule domain-no-clients. The
// clients of PostgreSQL and Kafka are left out: bff-no-postgres and
// bff-no-kafka reject them in the whole service, and the linter shows one
// finding a line, so the count could not tell the rules apart.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "net/http"

	_ "github.com/redis/go-redis/v9"
	_ "google.golang.org/grpc"
)
