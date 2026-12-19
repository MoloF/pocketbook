package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/realtime"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// theRequired set the two values that have no default: the tickets' key and
// the origins.
var theRequired = []string{"REALTIME_TICKET_KEY=0123456789abcdef0123456789abcdef", "REALTIME_ALLOWED_ORIGINS=https://app.example.com"}

// defaultConfig is what the service runs with when the required values are
// the only variables set: .env.example's values.
var defaultConfig = realtime.Config{
	HTTPAddr:            "127.0.0.1:8086",
	AdminAddr:           "127.0.0.1:8087",
	TracesEndpoint:      "http://localhost:4318/v1/traces",
	ShutdownTimeout:     10 * time.Second,
	KafkaBrokers:        []string{"localhost:9092"},
	TicketKey:           "0123456789abcdef0123456789abcdef",
	AllowedOrigins:      []string{"https://app.example.com"},
	MaxConnections:      1000,
	MaxGuestConnections: 500,
	MaxTopics:           200,
	MaxFrameBytes:       4096,
	CommandsPerSecond:   10,
	CommandBurst:        20,
	QueueFrames:         256,
	WriteTimeout:        5 * time.Second,
	PingInterval:        30 * time.Second,
	ReadHeaderTimeout:   2 * time.Second,
	MaxHeaderBytes:      8192,
}

func with(variables ...string) []string {
	return append(variables, theRequired...)
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      realtime.Config
		wantInErr string
	}{
		{name: "the required values alone keep the defaults", environ: theRequired, want: defaultConfig},
		{name: "no key of the tickets", environ: []string{theRequired[1]}, wantInErr: "REALTIME_TICKET_KEY"},
		{name: "a key of the tickets too short", environ: []string{theRequired[1], "REALTIME_TICKET_KEY=short"}, wantInErr: "REALTIME_TICKET_KEY"},
		{name: "no origins", environ: []string{theRequired[0]}, wantInErr: "REALTIME_ALLOWED_ORIGINS"},
		{name: "an origin with a path", environ: []string{theRequired[0], "REALTIME_ALLOWED_ORIGINS=https://app.example.com/"}, wantInErr: "REALTIME_ALLOWED_ORIGINS"},
		{name: "an origin without a scheme", environ: []string{theRequired[0], "REALTIME_ALLOWED_ORIGINS=app.example.com"}, wantInErr: "REALTIME_ALLOWED_ORIGINS"},
		{
			name:    "two origins",
			environ: []string{theRequired[0], "REALTIME_ALLOWED_ORIGINS=https://app.example.com,http://localhost:5173"},
			want: func() realtime.Config {
				c := defaultConfig
				c.AllowedOrigins = []string{"https://app.example.com", "http://localhost:5173"}
				return c
			}(),
		},
		// Every limit and every time is above zero: zero means "none" to
		// the library that takes it, or lets nothing through.
		{name: "no limit of connections", environ: with("REALTIME_MAX_CONNECTIONS=0"), wantInErr: "REALTIME_MAX_CONNECTIONS: must be positive"},
		{name: "no limit of guests", environ: with("REALTIME_MAX_GUEST_CONNECTIONS=0"), wantInErr: "REALTIME_MAX_GUEST_CONNECTIONS: must be positive"},
		// The guests never hold every connection; the players keep the
		// rest.
		{name: "guests as many as the connections", environ: with("REALTIME_MAX_GUEST_CONNECTIONS=1000"), wantInErr: "REALTIME_MAX_GUEST_CONNECTIONS: must be below REALTIME_MAX_CONNECTIONS"},
		{name: "no limit of topics", environ: with("REALTIME_MAX_TOPICS=0"), wantInErr: "REALTIME_MAX_TOPICS: must be positive"},
		{name: "a Kafka password without a user", environ: with("REALTIME_KAFKA_SASL_PASSWORD=secret"), wantInErr: "REALTIME_KAFKA_SASL_USERNAME, REALTIME_KAFKA_SASL_PASSWORD"},
		{name: "no limit of a message", environ: with("REALTIME_MAX_FRAME_BYTES=0"), wantInErr: "REALTIME_MAX_FRAME_BYTES: must be positive"},
		{name: "no commands a second", environ: with("REALTIME_COMMANDS_PER_SECOND=0"), wantInErr: "REALTIME_COMMANDS_PER_SECOND: must be positive"},
		{name: "no burst of commands", environ: with("REALTIME_COMMAND_BURST=0"), wantInErr: "REALTIME_COMMAND_BURST: must be positive"},
		{name: "no queue", environ: with("REALTIME_QUEUE_FRAMES=0"), wantInErr: "REALTIME_QUEUE_FRAMES: must be positive"},
		{name: "no time to write", environ: with("REALTIME_WRITE_TIMEOUT=0s"), wantInErr: "REALTIME_WRITE_TIMEOUT: must be positive"},
		{name: "no ping", environ: with("REALTIME_PING_INTERVAL=0s"), wantInErr: "REALTIME_PING_INTERVAL: must be positive"},
		{name: "no time for the headers", environ: with("REALTIME_READ_HEADER_TIMEOUT=0s"), wantInErr: "REALTIME_READ_HEADER_TIMEOUT: must be positive"},
		{name: "no limit of the headers", environ: with("REALTIME_MAX_HEADER_BYTES=0"), wantInErr: "REALTIME_MAX_HEADER_BYTES: must be positive"},
		{name: "no time to stop", environ: with("REALTIME_SHUTDOWN_TIMEOUT=0s"), wantInErr: "REALTIME_SHUTDOWN_TIMEOUT: must be positive"},
		// The client of Kafka pauses about 1 s twice on its way out when
		// the brokers are gone.
		{name: "a stop too short to leave Kafka", environ: with("REALTIME_SHUTDOWN_TIMEOUT=2999ms"), wantInErr: "REALTIME_SHUTDOWN_TIMEOUT: must be 3s at least"},
		{
			name:    "the shortest stop",
			environ: with("REALTIME_SHUTDOWN_TIMEOUT=3s"),
			want: func() realtime.Config {
				c := defaultConfig
				c.ShutdownTimeout = 3 * time.Second
				return c
			}(),
		},
		{
			name:    "limits of its own",
			environ: with("REALTIME_MAX_CONNECTIONS=5", "REALTIME_MAX_GUEST_CONNECTIONS=4", "REALTIME_QUEUE_FRAMES=64"),
			want: func() realtime.Config {
				c := defaultConfig
				c.MaxConnections, c.MaxGuestConnections, c.QueueFrames = 5, 4, 64
				return c
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[realtime.Config](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv = %v, want an error about %s", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The configuration comes from the argument, never from the process's
// environment.
func TestConfigFromEnv_onlyItsArgument(t *testing.T) {
	t.Setenv("REALTIME_MAX_CONNECTIONS", "7")
	got, err := svc.ConfigFromEnv[realtime.Config](theRequired)
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxConnections != 1000 {
		t.Errorf("ConfigFromEnv read the environment of the process: %+v", got)
	}
}

// The service's defaults are .env.example's values, and the file sets every
// variable of the service; the two required values have no default in the
// code.
func TestConfigFromEnv_envExample(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	example := map[string]string{}
	var environ []string
	for _, l := range strings.Split(string(data), "\n") {
		if key, value, found := strings.Cut(l, "="); found && !strings.HasPrefix(l, "#") {
			example[key] = value
			environ = append(environ, l)
		}
	}
	required := []string{
		"REALTIME_TICKET_KEY=" + example["REALTIME_TICKET_KEY"],
		"REALTIME_ALLOWED_ORIGINS=" + example["REALTIME_ALLOWED_ORIGINS"],
	}
	defaults, err := svc.ConfigFromEnv[realtime.Config](required)
	if err != nil {
		t.Fatal(err)
	}
	fromExample, err := svc.ConfigFromEnv[realtime.Config](environ)
	if err != nil {
		t.Fatal(err)
	}
	for _, variable := range []string{
		"REALTIME_HTTP_ADDR", "REALTIME_ADMIN_ADDR", "REALTIME_SHUTDOWN_TIMEOUT", "REALTIME_KAFKA_BROKERS",
		"REALTIME_TICKET_KEY", "REALTIME_ALLOWED_ORIGINS",
		"REALTIME_MAX_CONNECTIONS", "REALTIME_MAX_GUEST_CONNECTIONS", "REALTIME_MAX_TOPICS", "REALTIME_MAX_FRAME_BYTES",
		"REALTIME_COMMANDS_PER_SECOND", "REALTIME_COMMAND_BURST", "REALTIME_QUEUE_FRAMES",
		"REALTIME_WRITE_TIMEOUT", "REALTIME_PING_INTERVAL", "REALTIME_READ_HEADER_TIMEOUT", "REALTIME_MAX_HEADER_BYTES",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	} {
		if example[variable] == "" {
			t.Errorf(".env.example does not set %s", variable)
		}
	}
	if !reflect.DeepEqual(defaults, fromExample) {
		t.Errorf("defaults in the code = %+v, .env.example gives %+v", defaults, fromExample)
	}
}
