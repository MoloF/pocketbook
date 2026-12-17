// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/player/profile, the domain of player-service, and
// imports the clients of PostgreSQL, Kafka, gRPC, HTTP and Redis. `make
// lint` runs the linter on it and fails unless depguard rejects every one of
// them. depguard names one rule an import breaks, domain-no-clients here,
// though player-no-redis denies Redis too: each import counts once.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "net/http"

	_ "github.com/jackc/pgx/v5"
	_ "github.com/redis/go-redis/v9"
	_ "github.com/twmb/franz-go/pkg/kgo"
	_ "google.golang.org/grpc"
)
