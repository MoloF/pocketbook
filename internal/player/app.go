// Package player is player-service (MEC-PII): the one place that keeps the
// personal data of the players, and only encrypted. It serves PlayerService
// to BFF over gRPC — registration, the profile, the limits, the stub of KYC
// and the erasure — and writes PlayerUpdated, without personal data, through
// the outbox to player.events, where wallet-service keeps its projection. It
// calls no service and reads no topic.
package player

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pgpool"
	"github.com/MoloF/pocketbook/pkg/pii"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the service.name of the spans.
const serviceName = "player"

// poolName is the name of the pool in the label pool of its metrics, as
// wallet-service names its pools.
const poolName = "player"

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add pgpool.CloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	listeners, err := svc.Listen(ctx, cfg.AdminAddr, cfg.GRPCAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0], listeners[1])
}

// serve runs the service on the two listeners and closes them before
// returning. Run is split in two so that a test can listen on free ports and
// know their numbers.
func serve(ctx context.Context, cfg Config, admin, grpcListener net.Listener) error {
	closeListeners := func() {
		_ = admin.Close()
		_ = grpcListener.Close()
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{ServiceName: serviceName, TracesEndpoint: cfg.TracesEndpoint})
	if err != nil {
		closeListeners()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	p, err := open(ctx, cfg, telemetry, grpcListener)
	if err != nil {
		closeListeners()
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := stopTelemetry(stopCtx); err != nil {
			telemetry.Logger.Warn("spans not exported before shutdown", "error", err.Error())
		}
		return err
	}
	// The service keeps nothing in memory it could lose or still have to
	// read: it is ready as long as it runs. The calls stop first, then the
	// relay, then the pool they work through.
	return svc.Serve(ctx, svc.Process{
		Name:            "player-service",
		StartAttrs:      []any{"admin_addr", admin.Addr().String(), "grpc_addr", grpcListener.Addr().String()},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           admin,
		Servers:         []svc.Server{p.grpc},
		Background: func(ctx context.Context) error {
			p.relay.Run(ctx)
			return nil
		},
		Close: func(context.Context) { p.close() },
	})
}

// parts are the pieces of the service that run between its start and its
// stop.
type parts struct {
	pool     *pgxpool.Pool
	producer *kafkax.Producer
	relay    *outbox.Relay
	grpc     *grpcx.Server
	logger   *slog.Logger
}

// open derives the keys, connects the service to its database, checks that
// the table of the outbox is in its schema, and prepares the relay and the
// API on grpcListener, with the metrics on /metrics and a watchdog over the
// loops of the relay. Nothing runs yet. On an error nothing is left open.
func open(ctx context.Context, cfg Config, telemetry *obs.Telemetry, grpcListener net.Listener) (p *parts, err error) {
	logger := telemetry.Logger
	p = &parts{logger: logger}
	defer func() {
		if err != nil {
			p.close()
			p = nil
		}
	}()

	keys, err := pii.NewKeys([]byte(cfg.MasterKey), []byte(cfg.BlindIndexKey))
	if err != nil {
		return p, err
	}
	p.pool, err = pgpool.Open(ctx, pgpool.Config{DSN: cfg.PostgresDSN, Variable: "PLAYER_POSTGRES_DSN", MaxConns: cfg.PostgresPoolMaxConns})
	if err != nil {
		return p, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, pgpool.ConnectTimeout)
	defer cancel()
	if err := outbox.Check(checkCtx, p.pool); err != nil {
		return p, err
	}

	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		return p, err
	}
	if p.producer, err = kafkax.NewProducer(kafkax.ProducerConfig{Brokers: cfg.KafkaBrokers}); err != nil {
		return p, err
	}
	if p.relay, err = outbox.NewRelay(outbox.DefaultRelayConfig(), p.pool, p.producer, logger, watchdog); err != nil {
		return p, err
	}
	service := NewService(p.pool, keys, cfg.topicOrStand(), cfg.Currencies, cfg.MaxInFlight)
	service.signupTTL = cfg.SignupTTL
	p.grpc, err = NewGRPCServer(grpcListener, service, logger, telemetry.Tracer(), cfg.GRPCDefaultTimeout, cfg.GRPCMaxConcurrentStreams, cfg.GRPCMaxMessageBytes)
	if err != nil {
		return p, err
	}

	metrics := slices.Concat(
		pgpool.Collectors(p.pool, poolName),
		p.relay.Collectors(),
		watchdog.Collectors(),
	)
	if err := telemetry.Register(metrics...); err != nil {
		return p, err
	}
	return p, nil
}

// close closes what open opened, the producer and the pool; what was never
// opened is skipped.
func (p *parts) close() {
	if p.producer != nil {
		p.producer.Close()
	}
	if p.pool != nil && !pgpool.Close(p.pool) {
		p.logger.Warn("PostgreSQL connections not closed before shutdown", "pool", poolName, "waited", pgpool.CloseTimeout.String())
	}
}
