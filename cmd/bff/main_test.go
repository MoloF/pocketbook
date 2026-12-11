package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/bff"
)

// theSecrets set the two values that have no default: nothing connects or
// signs with them in these tests.
var theSecrets = []string{"BFF_REDIS_PASSWORD=secret", "REALTIME_TICKET_KEY=0123456789abcdef0123456789abcdef"}

// defaultConfig is what the service runs with when the secrets are the only
// variables set: the values of .env.example, but for the profile.
var defaultConfig = bff.Config{
	HTTPAddr:            "127.0.0.1:8084",
	AdminAddr:           "127.0.0.1:8085",
	TracesEndpoint:      "http://localhost:4318/v1/traces",
	ShutdownTimeout:     10 * time.Second,
	Profile:             "prod",
	ReadHeaderTimeout:   2 * time.Second,
	ReadTimeout:         5 * time.Second,
	WriteTimeout:        10 * time.Second,
	IdleTimeout:         time.Minute,
	MaxHeaderBytes:      16384,
	MaxBodyBytes:        16384,
	MaxInFlight:         256,
	Issuer:              "http://localhost:8080/realms/pocketbook",
	Audience:            "pocketbook-bff",
	JWKSURL:             "http://localhost:8080/realms/pocketbook/protocol/openid-connect/certs",
	JWKSRefreshInterval: 5 * time.Minute,
	JWKSTimeout:         5 * time.Second,
	WalletAddr:          "127.0.0.1:9081",
	WalletTimeout:       5 * time.Second,
	RedisAddr:           "localhost:6379",
	RedisUser:           "bff",
	RedisPassword:       "secret",
	RedisPoolSize:       8,
	RedisTimeout:        time.Second,
	RateLimitPerSecond:  20,
	TicketKey:           "0123456789abcdef0123456789abcdef",
}

func with(variables ...string) []string {
	return append(variables, theSecrets...)
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      bff.Config
		wantInErr string
	}{
		{name: "the secrets alone keep the defaults", environ: theSecrets, want: defaultConfig},
		{name: "no password of Redis", environ: []string{theSecrets[1]}, wantInErr: "BFF_REDIS_PASSWORD"},
		{name: "no key of the tickets", environ: []string{theSecrets[0]}, wantInErr: "REALTIME_TICKET_KEY"},
		{name: "a key of the tickets too short", environ: []string{theSecrets[0], "REALTIME_TICKET_KEY=short"}, wantInErr: "REALTIME_TICKET_KEY"},
		// Every limit and every time is above zero: zero means "none" to
		// the library that takes it, or lets nothing through.
		{name: "no limit of requests in flight", environ: with("BFF_MAX_IN_FLIGHT=0"), wantInErr: "BFF_MAX_IN_FLIGHT: must be positive"},
		{name: "no limit of the body", environ: with("BFF_MAX_BODY_BYTES=0"), wantInErr: "BFF_MAX_BODY_BYTES: must be positive"},
		{name: "no limit of the headers", environ: with("BFF_MAX_HEADER_BYTES=0"), wantInErr: "BFF_MAX_HEADER_BYTES: must be positive"},
		{name: "no time for the headers", environ: with("BFF_READ_HEADER_TIMEOUT=0s"), wantInErr: "BFF_READ_HEADER_TIMEOUT: must be positive"},
		{name: "no time for the request", environ: with("BFF_READ_TIMEOUT=0s"), wantInErr: "BFF_READ_TIMEOUT: must be positive"},
		{name: "no time for the answer", environ: with("BFF_WRITE_TIMEOUT=0s"), wantInErr: "BFF_WRITE_TIMEOUT: must be positive"},
		{name: "no time for an idle connection", environ: with("BFF_IDLE_TIMEOUT=0s"), wantInErr: "BFF_IDLE_TIMEOUT: must be positive"},
		{name: "no deadline of a call of the wallet", environ: with("BFF_WALLET_TIMEOUT=0s"), wantInErr: "BFF_WALLET_TIMEOUT: must be positive"},
		{name: "a call of the wallet that outlives the answer", environ: with("BFF_WALLET_TIMEOUT=10s"), wantInErr: "BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "a call of the wallet that leaves no time to answer", environ: with("BFF_WALLET_TIMEOUT=9600ms"), wantInErr: "BFF_WALLET_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "no time to write an answer", environ: with("BFF_WRITE_TIMEOUT=500ms", "BFF_WALLET_TIMEOUT=100ms"), wantInErr: "BFF_WRITE_TIMEOUT: must be longer than 500ms"},
		{name: "a body read after the deadline of the request", environ: with("BFF_READ_TIMEOUT=9500ms"), wantInErr: "BFF_READ_TIMEOUT: must be shorter than BFF_WRITE_TIMEOUT less 500ms"},
		{name: "a body read just within it", environ: with("BFF_READ_TIMEOUT=9400ms"), want: func() bff.Config {
			c := defaultConfig
			c.ReadTimeout = 9400 * time.Millisecond
			return c
		}()},
		{name: "no pool of Redis", environ: with("BFF_REDIS_POOL_SIZE=0"), wantInErr: "BFF_REDIS_POOL_SIZE: must be positive"},
		{name: "no time for Redis", environ: with("BFF_REDIS_TIMEOUT=0s"), wantInErr: "BFF_REDIS_TIMEOUT: must be positive"},
		{name: "no limit of requests of a player", environ: with("BFF_RATE_LIMIT_PER_SECOND=0"), wantInErr: "BFF_RATE_LIMIT_PER_SECOND: must be positive"},
		{name: "no interval of the keys", environ: with("BFF_JWKS_REFRESH_INTERVAL=0s"), wantInErr: "BFF_JWKS_REFRESH_INTERVAL: must be positive"},
		{name: "no time to read the keys", environ: with("BFF_JWKS_TIMEOUT=0s"), wantInErr: "BFF_JWKS_TIMEOUT: must be positive"},
		{name: "no time to stop", environ: with("BFF_SHUTDOWN_TIMEOUT=0s"), wantInErr: "BFF_SHUTDOWN_TIMEOUT: must be positive"},
		{name: "a profile that is none", environ: with("BFF_PROFILE=staging"), wantInErr: "BFF_PROFILE"},
		{
			name:    "the profile of the stand",
			environ: with("BFF_PROFILE=dev", "BFF_RATE_LIMIT_PER_SECOND=5"),
			want: func() bff.Config {
				c := defaultConfig
				c.Profile, c.RateLimitPerSecond = "dev", 5
				return c
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configFromEnv(tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("configFromEnv = %v, want an error about %s", err, tt.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("configFromEnv = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The configuration comes from the argument, never from the environment of
// the process.
func TestConfigFromEnvReadsOnlyItsArgument(t *testing.T) {
	t.Setenv("BFF_REDIS_PASSWORD", "from-the-process")
	t.Setenv("BFF_PROFILE", "dev")
	got, err := configFromEnv(theSecrets)
	if err != nil {
		t.Fatal(err)
	}
	if got.RedisPassword != "secret" || got.Profile != "prod" {
		t.Errorf("configFromEnv read the environment of the process: %+v", got)
	}
}

// The defaults of the service are the values of .env.example, and the file
// sets every variable of the service. Two exceptions: the secrets have no
// default in the code, and the profile of the stand is dev, while a BFF
// started without BFF_PROFILE gives no free money.
func TestDefaultsMatchEnvExample(t *testing.T) {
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
	defaults, err := configFromEnv([]string{
		"BFF_REDIS_PASSWORD=" + example["BFF_REDIS_PASSWORD"],
		"REALTIME_TICKET_KEY=" + example["REALTIME_TICKET_KEY"],
	})
	if err != nil {
		t.Fatal(err)
	}
	fromExample, err := configFromEnv(environ)
	if err != nil {
		t.Fatal(err)
	}
	for _, variable := range []string{
		"BFF_HTTP_ADDR", "BFF_ADMIN_ADDR", "BFF_SHUTDOWN_TIMEOUT", "BFF_PROFILE",
		"BFF_READ_HEADER_TIMEOUT", "BFF_READ_TIMEOUT", "BFF_WRITE_TIMEOUT", "BFF_IDLE_TIMEOUT",
		"BFF_MAX_HEADER_BYTES", "BFF_MAX_BODY_BYTES", "BFF_MAX_IN_FLIGHT",
		"BFF_OIDC_ISSUER", "BFF_OIDC_AUDIENCE", "BFF_JWKS_URL", "BFF_JWKS_REFRESH_INTERVAL", "BFF_JWKS_TIMEOUT",
		"BFF_WALLET_GRPC_ADDR", "BFF_WALLET_TIMEOUT",
		"BFF_REDIS_ADDR", "BFF_REDIS_USER", "BFF_REDIS_PASSWORD", "BFF_REDIS_POOL_SIZE", "BFF_REDIS_TIMEOUT",
		"BFF_RATE_LIMIT_PER_SECOND", "REALTIME_TICKET_KEY", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
	} {
		if example[variable] == "" {
			t.Errorf(".env.example does not set %s", variable)
		}
	}
	if fromExample.Profile != "dev" {
		t.Errorf("BFF_PROFILE of .env.example = %q, want dev: the stand tops players up", fromExample.Profile)
	}
	fromExample.Profile = defaults.Profile
	if !reflect.DeepEqual(defaults, fromExample) {
		t.Errorf("defaults in the code = %+v, .env.example gives %+v", defaults, fromExample)
	}
}
