package chain

import "os"

// RealtimeEnv is the environment of realtime-service: the harness's own
// without any secret but the ticket key, and with the service's variables
// set.
func RealtimeEnv(cfg Config) []string {
	return append(WithoutVariables(os.Environ(), SecretVariables...),
		"REALTIME_HTTP_ADDR="+cfg.RealtimeAddr,
		"REALTIME_ADMIN_ADDR="+cfg.RealtimeAdminAddr,
		"REALTIME_KAFKA_BROKERS="+cfg.KafkaBroker,
		"REALTIME_SHUTDOWN_TIMEOUT="+ServiceShutdown.String(),
		"REALTIME_ALLOWED_ORIGINS="+cfg.RealtimeOrigins,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="+cfg.TracesEndpoint,
		TicketKeyVariable+"="+cfg.TicketKey,
	)
}
