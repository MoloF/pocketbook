package settlement

import (
	"errors"
	"fmt"
	"time"
)

// Config is the configuration of settlement-service. cmd/settlement fills it
// from the environment by the tags: env names the variable of a field and
// envDefault the value the field gets when the variable is unset or empty.
// The defaults are the values of .env.example.
//
// The connection string has no default: it holds a password, and a password
// is not written in the code. Without it the service does not start.
type Config struct {
	// AdminAddr is the address /healthz and /metrics are served on. The
	// service has no API of its own.
	AdminAddr string `env:"SETTLEMENT_ADMIN_ADDR" envDefault:"127.0.0.1:8088"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to let the work
	// in flight end, commit the offsets and export the spans still queued.
	ShutdownTimeout time.Duration `env:"SETTLEMENT_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// PostgresDSN is the connection string of the service: a URL or the
	// key=value form, under the role that owns the schema settlement, to its
	// alias of PgBouncer. The value never reaches a log line, a span or an
	// error.
	PostgresDSN string `env:"SETTLEMENT_POSTGRES_DSN,notEmpty"`
	// PostgresPoolMaxConns is the most connections the pool opens: the share
	// of one replica of the clients PgBouncer lets in under the alias.
	PostgresPoolMaxConns int32 `env:"SETTLEMENT_POSTGRES_POOL_MAX_CONNS" envDefault:"10"`
	// KafkaBrokers are the addresses the clients of Kafka first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"SETTLEMENT_KAFKA_BROKERS" envDefault:"localhost:9092"`
	// BatchSize is how many bets one page of a job settles, in one
	// transaction.
	BatchSize int `env:"SETTLEMENT_BATCH_SIZE" envDefault:"200"`
	// ResultHandlers and BetHandlers are how many handlers of feed.results
	// and of bet.events work on the database at once: one connection of the
	// pool each. The relay and the cleanup of the outbox take one each, and a
	// scrape of /metrics one more: the pool must have room for all of them.
	ResultHandlers int `env:"SETTLEMENT_RESULT_HANDLERS" envDefault:"2"`
	BetHandlers    int `env:"SETTLEMENT_BET_HANDLERS" envDefault:"4"`

	// topics are the topics of the stand when the zero value; a test puts
	// topics of its own here. No variable sets them.
	topics topics
}

// outboxConns are the connections of the pool the outbox takes: one for the
// relay, one for its cleanup and one for a scrape of /metrics, whose
// outbox_pending_rows and outbox_oldest_age_seconds query the table.
const outboxConns = 3

// topics are the Kafka topics the service reads and writes, and its consumer
// groups.
type topics struct {
	results, resultsGroup, bets, betsGroup, settlements string
}

// standTopics are the topics and groups of MEC-KAFKA.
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

// Validate checks the rules a value has to hold beyond having the type of
// its field. A broken rule is reported under the name of the environment
// variable.
func (c Config) Validate() error {
	switch {
	case c.AdminAddr == "":
		return errors.New("SETTLEMENT_ADMIN_ADDR: must not be empty")
	case c.ShutdownTimeout <= 0:
		return errors.New("SETTLEMENT_SHUTDOWN_TIMEOUT: must be positive")
	// The driver would take a size of zero or less for "not set" and pick
	// one of its own, unrelated to the limits of PgBouncer.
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
		return fmt.Errorf("SETTLEMENT_RESULT_HANDLERS, SETTLEMENT_BET_HANDLERS, SETTLEMENT_POSTGRES_POOL_MAX_CONNS: %d + %d handlers and %d connections of the outbox and of a scrape do not fit into a pool of %d",
			c.ResultHandlers, c.BetHandlers, outboxConns, c.PostgresPoolMaxConns)
	}
	return nil
}
