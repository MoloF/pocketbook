// Package postgres breaks an import boundary on purpose: it lives under a
// directory internal/bff and imports the driver of PostgreSQL, the database
// package of the standard library and the shared packages that keep tables,
// none of which BFF may reach. `make lint` runs the linter on it and fails
// unless depguard rejects every one of them by the rule bff-no-postgres.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package postgres

import (
	_ "database/sql"

	_ "github.com/jackc/pgx/v5"

	_ "github.com/MoloF/pocketbook/pkg/idem"
	_ "github.com/MoloF/pocketbook/pkg/inbox"
	_ "github.com/MoloF/pocketbook/pkg/outbox"
)
