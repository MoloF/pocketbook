package verdict

import (
	"testing"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// TestMain fails the package if a test leaves a goroutine running.
func TestMain(m *testing.M) {
	// The tests judge the RSS on every system, as the CI runner does.
	measure.FootprintMeasured = false
	goleak.VerifyTestMain(m)
}
