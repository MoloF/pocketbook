package feedsim

import (
	"io"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/internal/feedsim/scenario"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything runs.
func TestOpen_metrics(t *testing.T) {
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	f, err := open(standConfig(t, 1, 10, scenario.Topics{}), telemetry)
	if err != nil {
		t.Fatal(err)
	}
	defer f.producer.Close()
	obstest.CheckMetrics(t, telemetry)
}
