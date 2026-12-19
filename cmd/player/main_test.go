package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/player"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const (
	dsnOfTheTest   = "postgres://player:secret@db.example:6432/player"
	masterOfTest   = "master-secret-of-the-test-0123456789"
	indexOfTheTest = "index-secret-of-the-test-0123456789"
)

// theSecrets are the three values without a default.
var theSecrets = []string{
	"PLAYER_POSTGRES_DSN=" + dsnOfTheTest,
	"PLAYER_MASTER_KEY=" + masterOfTest,
	"PLAYER_BLIND_INDEX_KEY=" + indexOfTheTest,
}

// defaultConfig is what the service runs with when the secrets are the only
// variables set: the values of .env.example.
var defaultConfig = player.Config{
	AdminAddr:                "127.0.0.1:8089",
	GRPCAddr:                 "127.0.0.1:9089",
	TracesEndpoint:           "http://localhost:4318/v1/traces",
	ShutdownTimeout:          10 * time.Second,
	PostgresDSN:              dsnOfTheTest,
	PostgresPoolMaxConns:     5,
	MaxInFlight:              2,
	KafkaBrokers:             []string{"localhost:9092"},
	GRPCDefaultTimeout:       5 * time.Second,
	GRPCMaxConcurrentStreams: 64,
	GRPCMaxMessageBytes:      16384,
	Currencies:               []string{"USD", "EUR", "USDT"},
	SignupTTL:                24 * time.Hour,
	MasterKey:                masterOfTest,
	BlindIndexKey:            indexOfTheTest,
}

func with(variables ...string) []string {
	return append(append([]string{}, theSecrets...), variables...)
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      player.Config
		wantInErr string
	}{
		{name: "the secrets alone keep the defaults", environ: theSecrets, want: defaultConfig},
		{name: "no connection string", environ: theSecrets[1:], wantInErr: `"PLAYER_POSTGRES_DSN" should not be empty`},
		{name: "no master key", environ: []string{theSecrets[0], theSecrets[2]}, wantInErr: `"PLAYER_MASTER_KEY" should not be empty`},
		{name: "no key of the index", environ: theSecrets[:2], wantInErr: `"PLAYER_BLIND_INDEX_KEY" should not be empty`},
		{name: "a short master key", environ: with("PLAYER_MASTER_KEY=short"), wantInErr: "PLAYER_MASTER_KEY: must be 32 bytes at least"},
		{name: "the same key twice", environ: with("PLAYER_BLIND_INDEX_KEY=" + masterOfTest), wantInErr: "must differ"},
		// The calls and the outbox's and a scrape's three connections fit
		// into the pool, or the service does not start.
		{name: "calls that do not fit into the pool", environ: with("PLAYER_MAX_IN_FLIGHT=3"), wantInErr: "3 calls and 3 connections of the outbox and of a scrape do not fit into a pool of 5"},
		{name: "a pool too small for the outbox", environ: with("PLAYER_POSTGRES_POOL_MAX_CONNS=3", "PLAYER_MAX_IN_FLIGHT=1"), wantInErr: "do not fit into a pool of 3"},
		{name: "no calls at all", environ: with("PLAYER_MAX_IN_FLIGHT=0"), wantInErr: "PLAYER_MAX_IN_FLIGHT: must be at least 1"},
		{name: "no limit of streams", environ: with("PLAYER_GRPC_MAX_CONCURRENT_STREAMS=0"), wantInErr: "PLAYER_GRPC_MAX_CONCURRENT_STREAMS: must be positive"},
		{name: "no limit of a message", environ: with("PLAYER_GRPC_MAX_MESSAGE_BYTES=0"), wantInErr: "PLAYER_GRPC_MAX_MESSAGE_BYTES: must be positive"},
		{name: "no time to stop", environ: with("PLAYER_SHUTDOWN_TIMEOUT=0s"), wantInErr: "PLAYER_SHUTDOWN_TIMEOUT: must be positive"},
		{name: "a currency too long", environ: with("PLAYER_CURRENCIES=USD,ABCDEFGHI"), wantInErr: "PLAYER_CURRENCIES"},
		{name: "no time to live of a registration", environ: with("PLAYER_SIGNUP_TTL=0s"), wantInErr: "PLAYER_SIGNUP_TTL: must be positive"},
		{name: "a Kafka user without a password", environ: with("PLAYER_KAFKA_SASL_USERNAME=player"), wantInErr: "PLAYER_KAFKA_SASL_USERNAME, PLAYER_KAFKA_SASL_PASSWORD"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[player.Config](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv error = %v, want one with %s", err, tt.wantInErr)
				}
				for _, secret := range []string{"secret", masterOfTest, indexOfTheTest} {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("the error shows a secret: %q", err.Error())
					}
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

// The defaults in the code are the values .env.example writes down, and the
// file sets every variable of the service.
func TestConfigFromEnv_envExample(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	var environ []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "PLAYER_") || strings.HasPrefix(line, "OTEL_") {
			environ = append(environ, line)
		}
	}
	got, err := svc.ConfigFromEnv[player.Config](environ)
	if err != nil {
		t.Fatal(err)
	}
	want := defaultConfig
	want.PostgresDSN, want.MasterKey, want.BlindIndexKey = got.PostgresDSN, got.MasterKey, got.BlindIndexKey
	if !reflect.DeepEqual(got, want) {
		t.Errorf(".env.example gives %+v, the defaults are %+v", got, want)
	}
}
