package realtime

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/MoloF/pocketbook/pkg/ticket"
)

// Config is the configuration of realtime-service. cmd/realtime fills it from
// the environment by the tags: env names the variable of a field and
// envDefault the value the field gets when the variable is unset or empty.
// The defaults are the values of .env.example.
//
// Two values have no default: the key of the tickets is a secret, and the
// origins a browser may connect from are those of the deployment. Without
// either the service does not start.
type Config struct {
	// HTTPAddr is the address the WebSocket endpoint GET /ws is served on.
	HTTPAddr string `env:"REALTIME_HTTP_ADDR" envDefault:"127.0.0.1:8086"`
	// AdminAddr is the address /healthz and /metrics are served on, apart
	// from the endpoint of the clients.
	AdminAddr string `env:"REALTIME_ADMIN_ADDR" envDefault:"127.0.0.1:8087"`
	// TracesEndpoint is the URL of the Collector's OTLP/HTTP traces receiver.
	TracesEndpoint string `env:"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT" envDefault:"http://localhost:4318/v1/traces"`
	// ShutdownTimeout is the time the service has to stop: to close every
	// connection with 1001, to leave its consumer groups and to export the
	// spans still queued (DEC-100090).
	ShutdownTimeout time.Duration `env:"REALTIME_SHUTDOWN_TIMEOUT" envDefault:"10s"`
	// KafkaBrokers are the addresses the clients of Kafka first connect to,
	// separated by commas.
	KafkaBrokers []string `env:"REALTIME_KAFKA_BROKERS" envDefault:"localhost:9092"`

	// TicketKey is the key BFF signs the tickets with. The value never
	// reaches a log line, a span or an error.
	TicketKey string `env:"REALTIME_TICKET_KEY,notEmpty"`
	// AllowedOrigins are the origins a browser may open a connection from,
	// separated by commas, each as scheme://host[:port]. A handshake that
	// carries another Origin is refused with 403; one without Origin comes
	// from no browser and is let in.
	AllowedOrigins []string `env:"REALTIME_ALLOWED_ORIGINS,notEmpty"`

	// MaxConnections is the most connections the instance holds; a
	// handshake above it is refused with 503.
	MaxConnections int `env:"REALTIME_MAX_CONNECTIONS" envDefault:"1000"`
	// MaxGuestConnections is the most of them guests hold, with a ticket of
	// no player: a handshake of a guest above it is refused with 503, and
	// the rest stays for the players (DEC-100172).
	MaxGuestConnections int `env:"REALTIME_MAX_GUEST_CONNECTIONS" envDefault:"500"`
	// MaxTopics is the most topics one connection is subscribed to.
	MaxTopics int `env:"REALTIME_MAX_TOPICS" envDefault:"200"`
	// MaxFrameBytes is the largest message a client may send.
	MaxFrameBytes int `env:"REALTIME_MAX_FRAME_BYTES" envDefault:"4096"`
	// A client sends CommandsPerSecond commands a second on average and
	// CommandBurst at once; one more closes its connection with 1008.
	CommandsPerSecond int `env:"REALTIME_COMMANDS_PER_SECOND" envDefault:"10"`
	CommandBurst      int `env:"REALTIME_COMMAND_BURST" envDefault:"20"`
	// QueueFrames is the most messages waiting to be written to one client;
	// a client whose queue is full is closed with 1013.
	QueueFrames int `env:"REALTIME_QUEUE_FRAMES" envDefault:"256"`
	// WriteTimeout is the time one message, or one ping and its pong, has
	// to reach the client.
	WriteTimeout time.Duration `env:"REALTIME_WRITE_TIMEOUT" envDefault:"5s"`
	// PingInterval is how often a connection is pinged.
	PingInterval time.Duration `env:"REALTIME_PING_INTERVAL" envDefault:"30s"`
	// ReadHeaderTimeout and MaxHeaderBytes bound the handshake: the time a
	// client has to send its whole request, a body it declares included,
	// and the size of its headers.
	ReadHeaderTimeout time.Duration `env:"REALTIME_READ_HEADER_TIMEOUT" envDefault:"2s"`
	MaxHeaderBytes    int           `env:"REALTIME_MAX_HEADER_BYTES" envDefault:"8192"`

	// topics are the topics of the stand when the zero value; a test puts
	// topics of its own here. No variable sets them.
	topics topics
	// now is the clock of the tickets, the sessions and the limit of the
	// commands, time.Now when nil; a test sets its own. No variable sets
	// it.
	now func() time.Time
}

// minShutdownTimeout is the shortest REALTIME_SHUTDOWN_TIMEOUT taken.
const minShutdownTimeout = 3 * time.Second

// topics are the Kafka topics the service reads (MEC-KAFKA).
type topics struct {
	line, bets, wallet string
}

// defaultTopics are the topics of the stand.
var defaultTopics = topics{line: "line.odds", bets: "bet.events", wallet: "wallet.events"}

func (c Config) topicsToRead() topics {
	if c.topics == (topics{}) {
		return defaultTopics
	}
	return c.topics
}

func (c Config) clock() func() time.Time {
	if c.now == nil {
		return time.Now
	}
	return c.now
}

// Validate checks the rules a value has to hold beyond having the type of its
// field. A broken rule is reported under the name of the environment variable.
func (c Config) Validate() error {
	// Every limit and every time is written out and above zero: zero would
	// mean "none" to the library that takes it, or nothing would pass.
	positive := []struct {
		name  string
		value int64
	}{
		{"REALTIME_SHUTDOWN_TIMEOUT", int64(c.ShutdownTimeout)},
		{"REALTIME_MAX_CONNECTIONS", int64(c.MaxConnections)},
		{"REALTIME_MAX_GUEST_CONNECTIONS", int64(c.MaxGuestConnections)},
		{"REALTIME_MAX_TOPICS", int64(c.MaxTopics)},
		{"REALTIME_MAX_FRAME_BYTES", int64(c.MaxFrameBytes)},
		{"REALTIME_COMMANDS_PER_SECOND", int64(c.CommandsPerSecond)},
		{"REALTIME_COMMAND_BURST", int64(c.CommandBurst)},
		{"REALTIME_QUEUE_FRAMES", int64(c.QueueFrames)},
		{"REALTIME_WRITE_TIMEOUT", int64(c.WriteTimeout)},
		{"REALTIME_PING_INTERVAL", int64(c.PingInterval)},
		{"REALTIME_READ_HEADER_TIMEOUT", int64(c.ReadHeaderTimeout)},
		{"REALTIME_MAX_HEADER_BYTES", int64(c.MaxHeaderBytes)},
	}
	for _, p := range positive {
		if p.value <= 0 {
			return fmt.Errorf("%s: must be positive", p.name)
		}
	}
	// The guests share the connections with the players, and never all of
	// them.
	if c.MaxGuestConnections >= c.MaxConnections {
		return errors.New("REALTIME_MAX_GUEST_CONNECTIONS: must be below REALTIME_MAX_CONNECTIONS")
	}
	// The readers leave their groups within the stop, and the client of
	// Kafka pauses about a second twice on its way out when the brokers are
	// gone: a shorter stop would run past its own time.
	if c.ShutdownTimeout < minShutdownTimeout {
		return fmt.Errorf("REALTIME_SHUTDOWN_TIMEOUT: must be %s at least", minShutdownTimeout)
	}
	required := []struct{ name, value string }{
		{"REALTIME_HTTP_ADDR", c.HTTPAddr},
		{"REALTIME_ADMIN_ADDR", c.AdminAddr},
	}
	for _, r := range required {
		if r.value == "" {
			return fmt.Errorf("%s: must not be empty", r.name)
		}
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("REALTIME_KAFKA_BROKERS: must not be empty")
	}
	if len(c.TicketKey) < ticket.MinKeyLength {
		return fmt.Errorf("REALTIME_TICKET_KEY: must be %d bytes at least", ticket.MinKeyLength)
	}
	if len(c.AllowedOrigins) == 0 {
		return errors.New("REALTIME_ALLOWED_ORIGINS: must not be empty")
	}
	for _, origin := range c.AllowedOrigins {
		if err := checkOrigin(origin); err != nil {
			return fmt.Errorf("REALTIME_ALLOWED_ORIGINS: %w", err)
		}
	}
	return nil
}

// checkOrigin accepts an origin as a browser sends it in the header Origin:
// a scheme, a host and maybe a port, nothing else. Anything more would never
// be equal to what a browser sends, and the origin would let no one in.
func checkOrigin(origin string) error {
	parsed, err := url.Parse(origin)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return fmt.Errorf("%q is not an origin like https://app.example.com", origin)
	}
	return nil
}
