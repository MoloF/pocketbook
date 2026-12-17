package player

import (
	"io"
	"net"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// open registers every metric of the service before anything runs.
func TestOpen_metrics(t *testing.T) {
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := open(t.Context(), testConfig(t.Context(), t), telemetry, grpcListener(t))
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	obstest.CheckMetrics(t, telemetry)
}

// grpcListener listens on a free port until the test ends.
func grpcListener(t *testing.T) net.Listener {
	t.Helper()
	listeners, err := svc.Listen(t.Context(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listeners[0].Close() })
	return listeners[0]
}
