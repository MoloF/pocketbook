package outbox_test

import (
	"testing"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// The contract set on a database holding nothing but the package's tables;
// a service runs the same set on its own schema.
func TestRelay_contract(t *testing.T) {
	outboxtest.Run(t, newPool)
}
