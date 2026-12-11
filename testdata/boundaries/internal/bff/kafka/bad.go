// Package kafka breaks an import boundary on purpose: it lives under a
// directory internal/bff and imports the Kafka client and the project's
// wrapper around it, which BFF must not use. `make lint` runs the linter on
// it and fails unless depguard rejects the imports by the rule bff-no-kafka.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package kafka

import (
	_ "github.com/twmb/franz-go/pkg/kgo"

	_ "github.com/MoloF/pocketbook/pkg/kafkax"
)
