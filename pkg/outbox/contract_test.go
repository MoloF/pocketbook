package outbox_test

import (
	"testing"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// The contract of the package, on a database that holds nothing but its own
// tables. A service runs the same set on its own schema.
func TestOutboxContract(t *testing.T) {
	outboxtest.Run(t, newPool)
}
