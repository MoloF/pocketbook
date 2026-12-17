package wallet

import (
	"io"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything runs. The
// stand's topics keep the consumer groups, a constant label of some series,
// the same on every run.
func TestOpen_metrics(t *testing.T) {
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := open(t.Context(), withDatabase(t, Config{topics: standTopics()}), telemetry, listen(t))
	if err != nil {
		t.Fatal(err)
	}
	defer p.close(telemetry.Logger)
	obstest.CheckMetrics(t, telemetry)
}
