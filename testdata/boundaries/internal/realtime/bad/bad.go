// Package bad breaks two import boundaries on purpose: it lives under a
// directory internal/realtime and imports the copy of the line that
// wallet-service keeps, a part of another service, the clients of Redis, of
// PostgreSQL and of gRPC, the database package of the standard library, the
// shared packages that keep tables and the blocks of pkg/ around a pool and
// a gRPC server, none of which realtime-service may reach. `make lint` runs
// the linter on it and fails unless depguard rejects the first by the rule
// realtime-own-internal-only and the other ten by the rule
// realtime-no-redis-postgres-grpc.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "database/sql"

	_ "github.com/jackc/pgx/v5"
	_ "github.com/redis/go-redis/v9"
	_ "google.golang.org/grpc"

	_ "github.com/MoloF/pocketbook/internal/wallet/betting"
	_ "github.com/MoloF/pocketbook/pkg/grpcx"
	_ "github.com/MoloF/pocketbook/pkg/idem"
	_ "github.com/MoloF/pocketbook/pkg/inbox"
	_ "github.com/MoloF/pocketbook/pkg/outbox"
	_ "github.com/MoloF/pocketbook/pkg/pgcheck"
	_ "github.com/MoloF/pocketbook/pkg/pgpool"
)
