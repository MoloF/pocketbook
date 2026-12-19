// Package player assembles and runs player-service, the one place that keeps
// the players' personal data, and only encrypted: its configuration, the
// wiring of its parts and its run through pkg/svc. It serves PlayerService
// to BFF over gRPC and writes PlayerUpdated, without personal data, through
// the outbox to player.events; it calls no service and reads no topic. It is
// the service layer, above the others: the domain in profile, the scenarios
// in app, the store, and the transport in grpcapi.
package player

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/MoloF/pocketbook/internal/player/app"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/pii"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// serviceName is the spans' service.name.
const serviceName = "player"

// Config is player-service's configuration. cmd/player fills it from the
// environment by the tags: env names a field's variable, and envDefault the
// value it gets when the variable is unset or empty. The defaults are
// .env.example's.
//
// The connection string and the keys' two secrets have no default: a
// password and a key are not written in the code. Without any of them the
// service does not start.
type Config struct {
	// AdminAddr is where /healthz and /metrics are served.
	AdminAddr string `env:"PLAYER_ADMIN_ADDR" envDefault:"127.0.0.1:8089"`
	// GRPCAddr is where PlayerService is served, with gRPC health beside it.
	// Only BFF calls it.
	GRPCAddr string `env:"PLAYER_GRPC_ADDR" envDefault:"127.0.0.1:9089"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ProfilesAddress is the URL of Pyroscope, where the service pushes its
	// profiles; empty, the default, profiles nothing.
	ProfilesAddress string `env:"PYROSCOPE_SERVER_ADDRESS"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// calls in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"PLAYER_SHUTDOWN_TIMEOUT" envDefault:"10s"`

	// PostgresDSN leads the service to its PgBouncer alias, under the role
	// that owns the schema player: a URL or the key=value form. It never
	// reaches a log line, a span or an error.
	PostgresDSN string `env:"PLAYER_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is one replica's share of the clients PgBouncer
	// lets in under the alias.
	PostgresPoolMaxConns int32 `env:"PLAYER_POSTGRES_POOL_MAX_CONNS" envDefault:"5"`
	// MaxInFlight is how many calls work on the database at once, one
	// connection each. A call above it waits for a turn, within its deadline,
	// and not in the pool. The outbox's relay and cleanup take a connection
	// each and a scrape of /metrics one more: the pool must have room for
	// all of them.
	MaxInFlight int `env:"PLAYER_MAX_IN_FLIGHT" envDefault:"2"`

	// KafkaBrokers are the addresses the relay's producer first connects to,
	// separated by commas.
	KafkaBrokers []string `env:"PLAYER_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// KafkaSASLUsername and KafkaSASLPassword are the account the producer
	// signs in with, by SCRAM-SHA-512: both or neither. Without them it
	// speaks PLAINTEXT, as to the broker of the compose stand.
	KafkaSASLUsername string `env:"PLAYER_KAFKA_SASL_USERNAME"`
	KafkaSASLPassword string `env:"PLAYER_KAFKA_SASL_PASSWORD"`

	// GRPCDefaultTimeout is the deadline of a call whose caller set none.
	GRPCDefaultTimeout time.Duration `env:"PLAYER_GRPC_DEFAULT_TIMEOUT" envDefault:"5s"`
	// GRPCMaxConcurrentStreams is the most calls the gRPC server handles at
	// once on one connection; a call above it waits at its client.
	GRPCMaxConcurrentStreams uint32 `env:"PLAYER_GRPC_MAX_CONCURRENT_STREAMS" envDefault:"64"`
	// GRPCMaxMessageBytes is the largest request the server reads: a name of
	// 200 bytes, an email of 254 and a document of 64 fit many times over.
	GRPCMaxMessageBytes int `env:"PLAYER_GRPC_MAX_MESSAGE_BYTES" envDefault:"16384"`

	// Currencies are those a player may register in, separated by commas:
	// the ones wallet-service takes.
	Currencies []string `env:"PLAYER_CURRENCIES" envDefault:"USD,EUR,USDT"`

	// SignupTTL is how long an unfinished registration, whose login BFF has
	// not made, holds its email: the next sign-up with that email after it
	// erases the registration and takes the email.
	SignupTTL time.Duration `env:"PLAYER_SIGNUP_TTL" envDefault:"24h"`

	// MasterKey and BlindIndexKey are the secrets the keys are derived from
	// (pkg/pii): 32 bytes each at least, and different. The values never
	// reach a log line, a span or an error.
	MasterKey     string `env:"PLAYER_MASTER_KEY,notEmpty"`
	BlindIndexKey string `env:"PLAYER_BLIND_INDEX_KEY,notEmpty"`

	// topic is the stand's when empty; a test puts one of its own here. No
	// variable sets it.
	topic string
}

// outboxConns are the pool's connections the outbox takes: one for the
// relay, one for its cleanup and one for a scrape of /metrics, whose
// outbox_pending_rows and outbox_oldest_age_seconds query the table.
const outboxConns = 3

// playersTopic is where PlayerUpdated goes on the stand.
const playersTopic = "player.events"

func (c Config) topicOrStand() string {
	if c.topic == "" {
		return playersTopic
	}
	return c.topic
}

// Validate checks what the types of the fields do not. A broken rule is
// reported under its variable's name.
func (c Config) Validate() error {
	if err := c.validateServing(); err != nil {
		return err
	}
	if err := c.validateClients(); err != nil {
		return err
	}
	if err := c.validateGRPC(); err != nil {
		return err
	}
	if err := c.validatePlayers(); err != nil {
		return err
	}
	_, err := pii.NewKeys([]byte(c.MasterKey), []byte(c.BlindIndexKey))
	return err
}

func (c Config) validateServing() error {
	switch {
	case c.AdminAddr == "":
		return errors.New("PLAYER_ADMIN_ADDR: must not be empty")
	case c.GRPCAddr == "":
		return errors.New("PLAYER_GRPC_ADDR: must not be empty")
	case c.ShutdownTimeout <= 0:
		return errors.New("PLAYER_SHUTDOWN_TIMEOUT: must be positive")
	}
	return nil
}

// validateClients checks the PostgreSQL pool and the Kafka brokers and account.
func (c Config) validateClients() error {
	switch {
	// The driver would take a size of zero or less for "not set" and pick
	// one of its own, unrelated to PgBouncer's limits.
	case c.PostgresPoolMaxConns <= 0:
		return errors.New("PLAYER_POSTGRES_POOL_MAX_CONNS: must be positive")
	case c.MaxInFlight < 1:
		return errors.New("PLAYER_MAX_IN_FLIGHT: must be at least 1")
	// Calls that could take every connection would leave the relay without
	// one, and no event would leave the outbox; or the scrape of /metrics,
	// and the outbox would drop out of its metrics.
	case int64(c.MaxInFlight)+outboxConns > int64(c.PostgresPoolMaxConns):
		return fmt.Errorf(
			"PLAYER_MAX_IN_FLIGHT, PLAYER_POSTGRES_POOL_MAX_CONNS: %d calls and %d connections of the outbox and of a scrape do not fit into a pool of %d",
			c.MaxInFlight, outboxConns, c.PostgresPoolMaxConns)
	case len(c.KafkaBrokers) == 0:
		return errors.New("PLAYER_KAFKA_BROKERS: at least one address is needed")
	}
	if err := c.kafkaSASL().Validate(); err != nil {
		return fmt.Errorf("PLAYER_KAFKA_SASL_USERNAME, PLAYER_KAFKA_SASL_PASSWORD: %w", err)
	}
	return nil
}

// kafkaSASL is the account of the producer.
func (c Config) kafkaSASL() kafkax.SASL {
	return kafkax.SASL{Username: c.KafkaSASLUsername, Password: c.KafkaSASLPassword}
}

func (c Config) validateGRPC() error {
	switch {
	case c.GRPCDefaultTimeout <= 0:
		return errors.New("PLAYER_GRPC_DEFAULT_TIMEOUT: must be positive")
	// grpc-go takes zero for "no limit".
	case c.GRPCMaxConcurrentStreams == 0:
		return errors.New("PLAYER_GRPC_MAX_CONCURRENT_STREAMS: must be positive")
	case c.GRPCMaxMessageBytes <= 0:
		return errors.New("PLAYER_GRPC_MAX_MESSAGE_BYTES: must be positive")
	}
	return nil
}

func (c Config) validatePlayers() error {
	switch {
	case c.SignupTTL <= 0:
		return errors.New("PLAYER_SIGNUP_TTL: must be positive")
	case len(c.Currencies) == 0 || slices.Contains(c.Currencies, ""):
		return errors.New("PLAYER_CURRENCIES: at least one currency is needed, and none may be empty")
	}
	_, err := c.players()
	return err
}

// players returns the scenarios' configuration, with PLAYER_CURRENCIES read
// into currencies. Validate checks the codes through it, as the value it
// checks cannot keep them; open uses what it returns.
func (c Config) players() (app.Config, error) {
	currencies := make([]money.Currency, len(c.Currencies))
	for i, code := range c.Currencies {
		currency, err := money.ParseCurrency(code)
		if err != nil {
			return app.Config{}, fmt.Errorf("PLAYER_CURRENCIES: a currency has at most %d characters", money.MaxCurrencyBytes)
		}
		currencies[i] = currency
	}
	return app.Config{Topic: c.topicOrStand(), Currencies: currencies, MaxInFlight: c.MaxInFlight, SignupTTL: c.SignupTTL}, nil
}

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

// serve runs the service on the two listeners and closes them before it
// returns: a test listens on free ports and knows their numbers.
func serve(ctx context.Context, cfg Config, admin, grpcListener net.Listener) error {
	closeListeners := func() {
		_ = admin.Close()
		_ = grpcListener.Close()
	}
	telemetry, stopTelemetry, err := obs.Setup(ctx, obs.Config{
		ServiceName:     serviceName,
		TracesEndpoint:  cfg.TracesEndpoint,
		ProfilesAddress: cfg.ProfilesAddress,
	})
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
