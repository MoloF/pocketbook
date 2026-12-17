package chain

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// settlementStartTimeout is how long settlement-service may take to answer
// its first /healthz.
const settlementStartTimeout = 15 * time.Second

// StartSettlement starts settlement-service and waits for its /healthz. On
// an error nothing of it is left running.
func StartSettlement(ctx context.Context, cfg Config, client *http.Client, logPath string, logger *log.Logger) (*Child, string, error) {
	adminURL, err := LocalURL(cfg.SettlementAddr)
	if err != nil {
		return nil, "", err
	}
	if harness.Answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, "", fmt.Errorf("something already answers at %s: stop the %s running there", adminURL, measure.SettlementProcess)
	}
	started, err := StartChild(logPath, StopGrace, cfg.OwnGroups, SettlementEnv(cfg), cfg.SettlementPath)
	if err != nil {
		return nil, "", err
	}
	if err := WaitReady(ctx, client, started, measure.SettlementProcess, adminURL+"/healthz", settlementStartTimeout); err != nil {
		started.Halt()
		return nil, "", fmt.Errorf("%w; its log is %s", err, logPath)
	}
	logger.Printf("settlement-service is up on %s, its log is %s", cfg.SettlementAddr, logPath)
	return started, adminURL + "/metrics", nil
}

// SettlementEnv is the environment of settlement-service: the harness's own
// without any secret but the service's connection string, and with the
// service's variables set.
func SettlementEnv(cfg Config) []string {
	return append(WithoutVariables(os.Environ(), SecretVariables...),
		"SETTLEMENT_ADMIN_ADDR="+cfg.SettlementAddr,
		"SETTLEMENT_KAFKA_BROKERS="+cfg.KafkaBroker,
		"SETTLEMENT_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		SettlementDSNVariable+"="+cfg.SettlementDSN,
	)
}
