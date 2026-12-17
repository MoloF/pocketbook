// Package bad breaks a layer boundary on purpose: it lives under a
// directory internal/wallet/events, the Kafka transport of wallet-service,
// and imports the driver of PostgreSQL, which the transport reaches only
// through the scenarios. `make lint` runs the linter on it and fails unless
// depguard rejects the import by the rule transport-no-database.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/jackc/pgx/v5"
