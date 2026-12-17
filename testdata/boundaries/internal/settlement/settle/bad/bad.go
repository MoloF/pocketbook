// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/settlement/settle, the domain of settlement-service,
// and imports the clients of PostgreSQL, Kafka and HTTP. `make lint` runs
// the linter on it and fails unless depguard rejects every one of them by
// the rule domain-no-clients. The clients of gRPC and Redis are left out:
// settlement-no-redis-grpc rejects them in the whole service, and the linter
// shows one finding a line, so the count could not tell the two rules apart.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "net/http"

	_ "github.com/jackc/pgx/v5"
	_ "github.com/twmb/franz-go/pkg/kgo"
)
