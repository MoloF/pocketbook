package bff

import (
	"io"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/obs/obstest"
)

// open registers every metric of the service before anything runs.
func TestOpen_metrics(t *testing.T) {
	cfg := testConfig(newJWKSServer(t).URL)
	cfg.HTTPAddr, cfg.AdminAddr, cfg.WalletAddr = "127.0.0.1:0", "127.0.0.1:0", "127.0.0.1:1"
	cfg.RedisAddr, cfg.RedisUser, cfg.RedisPassword = theStand.RedisAddr(t), "bff", theStand.RedisPassword(t, "bff")
	telemetry := obs.New(io.Discard, noop.NewTracerProvider())
	p, err := open(t.Context(), cfg, telemetry)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	obstest.CheckMetrics(t, telemetry)
}
