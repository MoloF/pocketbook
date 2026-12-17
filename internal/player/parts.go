package player

import (
	"context"
	"log/slog"
	"net"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/internal/player/grpcapi"
	"github.com/MoloF/pocketbook/pkg/grpcx"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pgpool"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// poolName is the pool's name in the label pool of its metrics, as
// wallet-service names its pools.
const poolName = "player"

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
// the outbox's table is in its schema, and prepares the relay and the API on
// grpcListener, with the metrics on /metrics and a watchdog over the relay's
// loops. Nothing runs yet. On an error nothing is left open.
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
	players := app.NewPlayers(app.Config{
		Topic:       cfg.topicOrStand(),
		Currencies:  cfg.Currencies,
		MaxInFlight: cfg.MaxInFlight,
		SignupTTL:   cfg.SignupTTL,
	}, p.pool, keys)
	p.grpc, err = grpcapi.NewGRPCServer(grpcListener, grpcapi.NewServer(players), logger, telemetry.Tracer(),
		cfg.GRPCDefaultTimeout, cfg.GRPCMaxConcurrentStreams, cfg.GRPCMaxMessageBytes)
	if err != nil {
		return p, err
	}

	return p, telemetry.Register(slices.Concat(
		pgpool.Collectors(p.pool, poolName),
		p.relay.Collectors(),
		watchdog.Collectors(),
	)...)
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
