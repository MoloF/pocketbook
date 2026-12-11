// Package bad breaks an import boundary on purpose: it lives under a
// directory internal/feedsim and imports line-service, which reads what
// feed-simulator writes. `make lint` runs the linter on it and fails unless
// depguard rejects the import by the rule feed-simulator-own-internal-only.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package bad

import _ "github.com/MoloF/pocketbook/internal/line"
