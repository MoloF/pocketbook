package settlement

import (
	"io"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything runs.
func TestOpen_metrics(t *testing.T) {
	cfg := Config{
		AdminAddr:            "127.0.0.1:0",
		ShutdownTimeout:      10 * time.Second,
		PostgresDSN:          theStand.NewDatabase(t.Context(), t),
		PostgresPoolMaxConns: 2,
		KafkaBrokers:         theStand.KafkaBrokers(t),
		BatchSize:            200,
		ResultHandlers:       2,
		BetHandlers:          4,
	}
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := open(t.Context(), cfg, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	obstest.CheckMetrics(t, telemetry)
}
