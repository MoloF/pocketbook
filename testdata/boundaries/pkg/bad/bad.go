// Package bad breaks an import boundary on purpose: it lives under a pkg/
// directory and imports internal/. `make lint` runs the linter on it and
// fails unless depguard rejects the import.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/MoloF/pocketbook/internal/wallet/app"
