// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/settlement/events, the Kafka transport of
// settlement-service, and imports the driver of PostgreSQL, the store and
// the queries sqlc generates under it, which the transport reaches only
// through the scenarios. `make lint` runs the linter on it and fails unless
// depguard rejects every one of them by the rule transport-no-database.
//
// depguard reads the import path and does not load the package.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/jackc/pgx/v5"

	_ "github.com/MoloF/pocketbook/internal/settlement/store"
	_ "github.com/MoloF/pocketbook/internal/settlement/store/settlementdb"
)
