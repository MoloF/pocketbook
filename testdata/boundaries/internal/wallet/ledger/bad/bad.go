// Package bad breaks an import boundary on purpose: it lives under a
// directory internal/wallet/ledger and imports the bets of the same
// service, their domain and their store. `make lint` runs the linter on it
// and fails unless depguard rejects both imports by the rule
// ledger-no-betting.
//
// depguard reads the import path and does not load the package.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import (
	_ "github.com/MoloF/pocketbook/internal/wallet/betting"
	_ "github.com/MoloF/pocketbook/internal/wallet/store"
)
