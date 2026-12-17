// Package postgres breaks an import boundary on purpose: it lives under a
// directory internal/bff and imports the driver of PostgreSQL, the database
// package of the standard library, the shared packages that keep tables and
// the blocks that open and check a pool, none of which BFF may reach. `make
// lint` runs the linter on it and fails unless depguard rejects every one of
// them by the rule bff-no-postgres.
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
	_ "github.com/MoloF/pocketbook/pkg/pgcheck"
	_ "github.com/MoloF/pocketbook/pkg/pgpool"
)
