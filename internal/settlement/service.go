// Package settlement assembles and runs settlement-service: its
// configuration, the wiring of its parts and its run through pkg/svc. It is
// the service layer, above the others: the domain in settle, the scenarios
// in app, the store, and the Kafka transport in events. The service calls
// no other and serves no API: Kafka in, Kafka out, its own schema between.
package settlement

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name, which Tempo finds the service by.
const serviceName = "settlement"

// Config is settlement-service's configuration. cmd/settlement fills it
// from the environment by the tags: env names a field's variable, and
// envDefault the value it gets when the variable is unset or empty. The
// defaults are .env.example's.
//
// The connection string has no default: it holds a password, which is not
// written in the code. Without it the service does not start.
type Config struct {
	// AdminAddr is where /healthz and /metrics are served. The service has
	// no API of its own.
	AdminAddr string `env:"SETTLEMENT_ADMIN_ADDR" envDefault:"127.0.0.1:8088"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`
	// ShutdownTimeout is the time the service has to stop: to let the work
	// in flight end, commit the offsets and export the spans still queued.
	ShutdownTimeout time.Duration `env:"SETTLEMENT_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// PostgresDSN leads to the service's PgBouncer alias, under the role
	// that owns the schema settlement: a URL or the key=value form. It never
	// reaches a log line, a span or an error.
	PostgresDSN string `env:"SETTLEMENT_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is one replica's share of the clients PgBouncer
	// lets in under the alias.
	PostgresPoolMaxConns int32 `env:"SETTLEMENT_POSTGRES_POOL_MAX_CONNS" envDefault:"10"`
	// KafkaBrokers are the addresses Kafka's clients first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"SETTLEMENT_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// KafkaSASLUsername and KafkaSASLPassword are the account Kafka's
	// clients sign in with, by SCRAM-SHA-512: both or neither. Without them
	// the clients speak PLAINTEXT, as to the broker of the compose stand.
	KafkaSASLUsername string `env:"SETTLEMENT_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword string `env:"SETTLEMENT_KAFKA_SASL_PASSWORD"`
	// BatchSize is how many bets a job's page settles, in one transaction.
	BatchSize int `env:"SETTLEMENT_BATCH_SIZE" envDefault:"200"`
	// ResultHandlers and BetHandlers are how many handlers of feed.results
	// and bet.events work on the database at once, one pool connection
	// each. The outbox relay and its cleanup take one each, and a scrape of
	// /metrics one more: the pool must have room for all of them.
	ResultHandlers int `env:"SETTLEMENT_RESULT_HANDLERS" envDefault:"2"`
	BetHandlers    int `env:"SETTLEMENT_BET_HANDLERS" envDefault:"4"`

	// topics are the stand's when the zero value; a test puts its own here.
	// No variable sets them.
	topics topics
}

// outboxConns are the pool connections the outbox takes: one for the
// relay, one for its cleanup and one for a scrape of /metrics, whose
// outbox_pending_rows and outbox_oldest_age_seconds query the table.
const outboxConns = 3

// topics are the Kafka topics the service reads and writes, and its consumer
// groups.
type topics struct {
	results, resultsGroup, bets, betsGroup, settlements string
}

func standTopics() topics {
	return topics{
		results:      "feed.results",
		resultsGroup: "settlement-results",
		bets:         "bet.events",
		betsGroup:    "settlement-bets",
		settlements:  "settlement.events",
	}
}

func (c Config) topicsOrStand() topics {
	if c.topics == (topics{}) {
		return standTopics()
	}
	return c.topics
}

// Validate checks what the types of the fields do not. A broken rule is
// reported under its variable's name.
func (c Config) Validate() error {
	switch {
	case c.AdminAddr == "":
		return errors.New("SETTLEMENT_ADMIN_ADDR: must not be empty")
	case c.ShutdownTimeout <= 0:
		return errors.New("SETTLEMENT_SHUTDOWN_TIMEOUT: must be positive")
	// The driver takes a size of zero or less for "not set" and picks one
	// of its own, unrelated to PgBouncer's limits.
	case c.PostgresPoolMaxConns <= 0:
		return errors.New("SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be positive")
	case len(c.KafkaBrokers) == 0:
		return errors.New("SETTLEMENT_KAFKA_BROKERS: at least one address is needed")
	case c.BatchSize < 1:
		return errors.New("SETTLEMENT_BATCH_SIZE: must be at least 1")
	case c.ResultHandlers < 1:
		return errors.New("SETTLEMENT_RESULT_HANDLERS: must be at least 1")
	case c.BetHandlers < 1:
		return errors.New("SETTLEMENT_BET_HANDLERS: must be at least 1")
	// Handlers that could take every connection would leave the relay
	// without one, and no settlement would leave the outbox; or the scrape
	// of /metrics, and the outbox would drop out of its metrics.
	case int64(c.ResultHandlers)+int64(c.BetHandlers)+outboxConns > int64(c.PostgresPoolMaxConns):
		return fmt.Errorf("SETTLEMENT_RESULT_HANDLERS, SETTLEMENT_BET_HANDLERS, SETTLEMENT_POSTGRES_POOL_MAX_CONNS: "+
			"%d + %d handlers and %d connections of the outbox and of a scrape do not fit into a pool of %d",
			c.ResultHandlers, c.BetHandlers, outboxConns, c.PostgresPoolMaxConns)
	}
	if err := c.kafkaSASL().Validate(); err != nil {
		return fmt.Errorf("SETTLEMENT_KAFKA_SASL_USERNAME, SETTLEMENT_KAFKA_SASL_PASSWORD: %w", err)
	}
	return nil
}

// kafkaSASL is the account of Kafka's clients.
func (c Config) kafkaSASL() kafkax.SASL {
	return kafkax.SASL{Username: c.KafkaSASLUsername, Password: c.KafkaSASLPassword}
}

// Run serves until ctx is cancelled, then stops within cfg.ShutdownTimeout;
// a database that hangs can add pgpool.CloseTimeout to that.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	listeners, err := svc.Listen(ctx, cfg.AdminAddr)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, listeners[0])
}

// serve runs the service with /healthz and /metrics on admin, and closes the
// listener before it returns: a test listens on a free port and knows its
// number.
func serve(ctx context.Context, cfg Config, admin net.Listener) error {
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:     serviceName,
		TracesEndpoint:  cfg.TracesEndpoint,
		ProfilesAddress: cfg.ProfilesAddress,
	})
	if err != nil {
		_ = admin.Close()
		return fmt.Errorf("set up telemetry: %w", err)
	}
	p, err := open(ctx, cfg, telemetry)
	if err != nil {
		_ = admin.Close()
		stopCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := stopTelemetry(stopCtx); err != nil {
			telemetry.Logger.Warn("spans not exported before shutdown", "error", err.Error())
		}
		return err
	}
	// The service keeps nothing in memory it could lose or still have to
	// read: it is ready as long as it runs. The work in flight is cancelled
	// with its query and its transaction rolled back; the consumers commit
	// what they processed and leave their groups; the pool closes only after
	// them, every connection back.
	return svc.Serve(ctx, svc.Process{
		Name:            "settlement-service",
		StartAttrs:      []any{"admin_addr", admin.Addr().String()},
		Telemetry:       telemetry,
		StopTelemetry:   stopTelemetry,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Admin:           admin,
		Background:      p.run,
		Close:           func(context.Context) { p.close() },
	})
}
