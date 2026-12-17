// Package bad breaks two import boundaries on purpose: it lives under a
// directory internal/settlement and imports the bets of wallet-service, a
// part of another service, the clients of Redis and of gRPC and the block of
// pkg/ around a gRPC server, which settlement-service has no use for: it
// reads and writes Kafka and its own schema only. `make lint` runs the
// linter on it and fails unless depguard rejects the first by the rule
// settlement-own-internal-only and the other three by the rule
// settlement-no-redis-grpc.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/redis/go-redis/v9"
	_ "google.golang.org/grpc"

	_ "github.com/MoloF/pocketbook/internal/wallet/betting"
	_ "github.com/MoloF/pocketbook/pkg/grpcx"
)
