package realtime

import (
	"io"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything connects.
func TestOpen_metrics(t *testing.T) {
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	if _, err := open(baseConfig(realtimetest.NewClock().Now), telemetry); err != nil {
		t.Fatal(err)
	}
	obstest.CheckMetrics(t, telemetry)
}
