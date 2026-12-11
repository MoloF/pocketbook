// Package bad breaks an import boundary on purpose: it lives under a
// directory internal/line and imports the copy of the line that
// wallet-service keeps, a part of another service. `make lint` runs the
// linter on it and fails unless depguard rejects the import by the rule
// line-own-internal-only.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/MoloF/pocketbook/internal/wallet/betting"
