package line

import (
	"io"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// openParts registers every metric of the service before anything runs. The
// stand's topics keep the consumer group, a constant label of some series,
// the same on every run.
func TestOpenParts_metrics(t *testing.T) {
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := openParts(testConfig(t, topics{}), telemetry)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	obstest.CheckMetrics(t, telemetry)
}
