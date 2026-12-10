// Package bad breaks an import boundary on purpose: it lives under a
// directory internal/wallet/ledger and imports the betting module of the
// same service. `make lint` runs the linter on it and fails unless depguard
// rejects the import by the rule ledger-no-betting.
//
// depguard reads the import path and does not load the package, so the rule
// is proved before the package betting exists.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/MoloF/pocketbook/internal/wallet/betting"
