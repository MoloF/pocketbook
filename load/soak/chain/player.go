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

// playerStartTimeout is how long player-service may take to answer its first
// /healthz.
const playerStartTimeout = 15 * time.Second

// StartPlayer starts player-service and waits for its /healthz. On an error
// nothing of it is left running.
func StartPlayer(ctx context.Context, cfg Config, client *http.Client, logPath string, logger *log.Logger) (*Child, string, error) {
	adminURL, err := LocalURL(cfg.PlayerAddr)
	if err != nil {
		return nil, "", err
	}
	if harness.Answers(ctx, client, adminURL+"/healthz") == nil {
		return nil, "", fmt.Errorf("something already answers at %s: stop the %s running there", adminURL, measure.PlayerProcess)
	}
	started, err := StartChild(logPath, StopGrace, cfg.OwnGroups, playerEnv(cfg), cfg.PlayerPath)
	if err != nil {
		return nil, "", err
	}
	if err := WaitReady(ctx, client, started, measure.PlayerProcess, adminURL+"/healthz", playerStartTimeout); err != nil {
		started.Halt()
		return nil, "", fmt.Errorf("%w; its log is %s", err, logPath)
	}
	logger.Printf("player-service is up on %s and %s, its log is %s", cfg.PlayerAddr, cfg.PlayerGRPCAddr, logPath)
	return started, adminURL + "/metrics", nil
}

// playerEnv is the environment of player-service: the harness's own without
// any secret but player-service's three, and with its variables set.
func playerEnv(cfg Config) []string {
	return append(WithoutVariables(os.Environ(), SecretVariables...),
		"PLAYER_ADMIN_ADDR="+cfg.PlayerAddr,
		"PLAYER_GRPC_ADDR="+cfg.PlayerGRPCAddr,
		"PLAYER_KAFKA_BROKERS="+cfg.KafkaBroker,
		"PLAYER_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		PlayerDSNVariable+"="+cfg.PlayerDSN,
		PlayerMasterKeyVariable+"="+cfg.PlayerMasterKey,
		PlayerIndexKeyVariable+"="+cfg.PlayerIndexKey,
	)
}
