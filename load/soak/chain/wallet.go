package chain

import "os"

// ServiceEnv is the environment of wallet-service: the harness's own,
// without the connection strings the service has no use for and without
// either Redis password, which it never touches, and with the service's
// variables set. Of two values for one variable the later wins.
func ServiceEnv(cfg Config) []string {
	env := append(WithoutVariables(os.Environ(), SecretVariables...),
		"WALLET_HTTP_ADDR="+cfg.ServiceAddr,
		"WALLET_GRPC_ADDR="+cfg.ServiceGRPCAddr,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		"WALLET_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		ServiceDSNVariable+"="+cfg.ServiceDSN,
		WorkerDSNVariable+"="+cfg.WorkerDSN,
		WalletSettlementDSNVariable+"="+cfg.WalletSettlementDSN,
		"WALLET_RECONCILE_INTERVAL="+cfg.ReconcileEvery.String(),
	)
	if cfg.KafkaBroker != "" {
		env = append(env, "WALLET_KAFKA_BROKERS="+cfg.KafkaBroker)
	}
	return env
}
