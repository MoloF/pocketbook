// Package bff assembles and runs BFF, the clients' one entry: its
// configuration, the wiring of its parts and its run through pkg/svc. BFF
// checks who asks and whether it may, and passes the request on: it holds no
// business rule, no Kafka, no database and no copy of a balance. It is the
// service layer, above the others: the rights in access, the HTTP transport
// in httpapi, and the adapters: Keycloak in realm, Redis in catalog,
// ratelimit and redisclient, the services' gRPC in grpcclient.
//
// The rules are written in MEC-BFF and RULE-BFF-NO-KAFKA.
package bff

import (
	"context"
	"fmt"
	"net"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name.
const serviceName = "bff"

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout.
func Run(ctx context.Context, cfg Config) error {
	listeners, err := svc.Listen(ctx, cfg.HTTPAddr, cfg.AdminAddr)
	if err != nil {
		return err
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:     serviceName,
		TracesEndpoint:  cfg.TracesEndpoint,
		ProfilesAddress: cfg.ProfilesAddress,
	})
	if err != nil {
		for _, listener := range listeners {
			_ = listener.Close()
		}
		return fmt.Errorf("set up telemetry: %w", err)
	}
	serveErr := Serve(ctx, cfg, telemetry, listeners[0], listeners[1])

	stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := stopTelemetry(stopCtx); err != nil {
		telemetry.Logger.Warn("spans not exported before shutdown", "error", err.Error())
	}
	return serveErr
}

// Serve runs BFF on the two listeners with the telemetry it is given until
// ctx is cancelled, then stops within cfg.ShutdownTimeout and closes the
// listeners: the API on api, /healthz and /metrics on admin. It is apart
// from Run so that a test can give BFF telemetry of its own: e2e/ puts BFF
// and wallet-service in one trace this way.
func Serve(ctx context.Context, cfg Config, telemetry *obs.Telemetry, api, admin net.Listener) error {
	p, err := open(ctx, cfg, telemetry)
	if err != nil {
		_ = api.Close()
		_ = admin.Close()
		return err
	}
	return p.serve(ctx, cfg, telemetry, api, admin)
}
