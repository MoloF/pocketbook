package player

import (
	"io"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything runs.
func TestOpen_metrics(t *testing.T) {
	cfg := Config{
		AdminAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0",
		ShutdownTimeout: 10 * time.Second,
		PostgresDSN:     theStand.NewDatabase(t.Context(), t), PostgresPoolMaxConns: 2, MaxInFlight: 2,
		KafkaBrokers:       theStand.KafkaBrokers(t),
		GRPCDefaultTimeout: 5 * time.Second, GRPCMaxConcurrentStreams: 64, GRPCMaxMessageBytes: 16384,
		Currencies: []string{"USD"},
		MasterKey:  strings.Repeat("m", 32), BlindIndexKey: strings.Repeat("i", 32),
	}
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := open(t.Context(), cfg, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	obstest.CheckMetrics(t, telemetry)
}
