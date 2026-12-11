// Package bad breaks an import boundary on purpose: it lives under a
// directory e2e and imports the internal/ of a service from a file that is
// not a test. Only the tests of e2e/ may. `make lint` runs the linter on it
// and fails unless depguard rejects the import by the rule
// internal-in-services-and-e2e-tests-only.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/MoloF/pocketbook/internal/wallet/betting"
