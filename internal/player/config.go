package player

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MoloF/pocketbook/pkg/pii"
)

// Config is the configuration of player-service. cmd/player fills it from
// the environment by the tags: env names the variable of a field and
// envDefault the value the field gets when the variable is unset or empty.
// The defaults are the values of .env.example.
//
// The connection string and the two secrets of the keys have no default: a
// password and a key are not written in the code. Without any of them the
// service does not start.
type Config struct {
	// AdminAddr is the address /healthz and /metrics are served on.
	AdminAddr string `env:"PLAYER_ADMIN_ADDR" envDefault:"127.0.0.1:8089"`
	// GRPCAddr is the address the gRPC API, PlayerService, is served on,
	// with the gRPC health service beside it. Only BFF calls it.
	GRPCAddr string `env:"PLAYER_GRPC_ADDR" envDefault:"127.0.0.1:9089"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to finish the
	// calls in flight and to export the spans still queued.
	ShutdownTimeout time.Duration `env:"PLAYER_SHUTDOWN_TIMEOUT" envDefault:"10s"`

	// PostgresDSN is the connection string of the service: a URL or the
	// key=value form, under the role that owns the schema player, to its
	// alias of PgBouncer. The value never reaches a log line, a span or an
	// error.
	PostgresDSN string `env:"PLAYER_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is the most connections the pool opens: the share
	// of one replica of the clients PgBouncer lets in under the alias.
	PostgresPoolMaxConns int32 `env:"PLAYER_POSTGRES_POOL_MAX_CONNS" envDefault:"5"`
	// MaxInFlight is how many calls work on the database at once: one
	// connection of the pool each. The calls above it wait for a turn, within
	// their deadline, and not in the pool. The relay and the cleanup of the
	// outbox take one connection each and a scrape of /metrics one more: the
	// pool must have room for all of them.
	MaxInFlight int `env:"PLAYER_MAX_IN_FLIGHT" envDefault:"2"`

	// KafkaBrokers are the addresses the producer of the relay first
	// connects to, separated by commas.
	KafkaBrokers []string `env:"PLAYER_KAFKA_BROKERS" envDefault:"localhost:9092"`

	// GRPCDefaultTimeout is the deadline of a call whose caller set none.
	GRPCDefaultTimeout time.Duration `env:"PLAYER_GRPC_DEFAULT_TIMEOUT" envDefault:"5s"`
	// GRPCMaxConcurrentStreams is the most calls the gRPC server handles at
	// once on one connection; a call above it waits at its client.
	GRPCMaxConcurrentStreams uint32 `env:"PLAYER_GRPC_MAX_CONCURRENT_STREAMS" envDefault:"64"`
	// GRPCMaxMessageBytes is the largest request the server reads: a name of
	// 200 bytes, an email of 254 and a document of 64 fit many times over.
	GRPCMaxMessageBytes int `env:"PLAYER_GRPC_MAX_MESSAGE_BYTES" envDefault:"16384"`

	// Currencies are the currencies a player may register in, separated by
	// commas: those wallet-service takes.
	Currencies []string `env:"PLAYER_CURRENCIES" envDefault:"USD,EUR,USDT"`

	// SignupTTL is how long an unfinished registration, whose login BFF has
	// not made, holds its email: the next sign-up with that email after it
	// erases the registration and takes the email (PR-100308).
	SignupTTL time.Duration `env:"PLAYER_SIGNUP_TTL" envDefault:"24h"`

	// MasterKey and BlindIndexKey are the secrets the keys are derived from
	// (pkg/pii): 32 bytes each at least, and different. The values never
	// reach a log line, a span or an error.
	MasterKey     string `env:"PLAYER_MASTER_KEY,notEmpty"`
	BlindIndexKey string `env:"PLAYER_BLIND_INDEX_KEY,notEmpty"`

	// topic is the topic of the stand when empty; a test puts one of its own
	// here. No variable sets it.
	topic string
}

// outboxConns are the connections of the pool the outbox takes: one for the
// relay, one for its cleanup and one for a scrape of /metrics, whose
// outbox_pending_rows and outbox_oldest_age_seconds query the table.
const outboxConns = 3

// playersTopic is the topic of the players (MEC-KAFKA).
const playersTopic = "player.events"

func (c Config) topicOrStand() string {
	if c.topic == "" {
		return playersTopic
	}
	return c.topic
}

// Validate checks the rules a value has to hold beyond having the type of
// its field. A broken rule is reported under the name of the environment
// variable.
func (c Config) Validate() error {
	switch {
	case c.AdminAddr == "":
		return errors.New("PLAYER_ADMIN_ADDR: must not be empty")
	case c.GRPCAddr == "":
		return errors.New("PLAYER_GRPC_ADDR: must not be empty")
	case c.ShutdownTimeout <= 0:
		return errors.New("PLAYER_SHUTDOWN_TIMEOUT: must be positive")
	// The driver would take a size of zero or less for "not set" and pick
	// one of its own, unrelated to the limits of PgBouncer.
	case c.PostgresPoolMaxConns <= 0:
		return errors.New("PLAYER_POSTGRES_POOL_MAX_CONNS: must be positive")
	case c.MaxInFlight < 1:
		return errors.New("PLAYER_MAX_IN_FLIGHT: must be at least 1")
	// Calls that could take every connection would leave the relay without
	// one, and no event would leave the outbox; or the scrape of /metrics,
	// and the outbox would drop out of its metrics.
	case int64(c.MaxInFlight)+outboxConns > int64(c.PostgresPoolMaxConns):
		return fmt.Errorf("PLAYER_MAX_IN_FLIGHT, PLAYER_POSTGRES_POOL_MAX_CONNS: %d calls and %d connections of the outbox and of a scrape do not fit into a pool of %d",
			c.MaxInFlight, outboxConns, c.PostgresPoolMaxConns)
	case len(c.KafkaBrokers) == 0:
		return errors.New("PLAYER_KAFKA_BROKERS: at least one address is needed")
	case c.GRPCDefaultTimeout <= 0:
		return errors.New("PLAYER_GRPC_DEFAULT_TIMEOUT: must be positive")
	// grpc-go takes zero for "no limit".
	case c.GRPCMaxConcurrentStreams == 0:
		return errors.New("PLAYER_GRPC_MAX_CONCURRENT_STREAMS: must be positive")
	case c.GRPCMaxMessageBytes <= 0:
		return errors.New("PLAYER_GRPC_MAX_MESSAGE_BYTES: must be positive")
	case c.SignupTTL <= 0:
		return errors.New("PLAYER_SIGNUP_TTL: must be positive")
	case len(c.Currencies) == 0 || slices.Contains(c.Currencies, ""):
		return errors.New("PLAYER_CURRENCIES: at least one currency is needed, and none may be empty")
	}
	for _, currency := range c.Currencies {
		if len(currency) > maxCurrencyLength {
			return fmt.Errorf("PLAYER_CURRENCIES: a currency has at most %d characters", maxCurrencyLength)
		}
	}
	_, err := pii.NewKeys([]byte(c.MasterKey), []byte(c.BlindIndexKey))
	return err
}
