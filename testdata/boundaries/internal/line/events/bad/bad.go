// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/line/events, the Kafka transport of line-service, and
// imports the driver of PostgreSQL and the catalog in Redis, which the
// service syncs from the line and its transport never writes. `make lint`
// runs the linter on it and fails unless depguard rejects both by the rule
// transport-no-database.
//
// depguard reads the import path and does not load the package.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/jackc/pgx/v5"

	_ "github.com/MoloF/pocketbook/internal/line/catalog"
)
