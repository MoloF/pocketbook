package main

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/MoloF/pocketbook/internal/settlement"
	"github.com/MoloF/pocketbook/pkg/svc"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const dsnOfTheTest = "postgres://settlement:secret@db.example:6432/settlement"

// defaultConfig is what the service runs with when the connection string is
// the only variable set: the values of .env.example.
var defaultConfig = settlement.Config{
	AdminAddr:            "127.0.0.1:8088",
	TracesEndpoint:       "http://localhost:4318/v1/traces",
	ShutdownTimeout:      10 * time.Second,
	PostgresDSN:          dsnOfTheTest,
	PostgresPoolMaxConns: 10,
	KafkaBrokers:         []string{"localhost:9092"},
	BatchSize:            200,
	ResultHandlers:       2,
	BetHandlers:          4,
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name      string
		environ   []string
		want      settlement.Config
		wantInErr string
	}{
		{name: "the connection string alone keeps the defaults", environ: []string{"SETTLEMENT_POSTGRES_DSN=" + dsnOfTheTest}, want: defaultConfig},
		{name: "no connection string", environ: nil, wantInErr: `"SETTLEMENT_POSTGRES_DSN" should not be empty`},
		{name: "an empty connection string", environ: []string{"SETTLEMENT_POSTGRES_DSN="}, wantInErr: `"SETTLEMENT_POSTGRES_DSN" should not be empty`},
		{
			name:      "handlers that do not fit into the pool",
			environ:   []string{"SETTLEMENT_POSTGRES_DSN=" + dsnOfTheTest, "SETTLEMENT_BET_HANDLERS=8"},
			wantInErr: "do not fit into a pool of 10",
		},
		{
			name: "every variable set",
			environ: []string{
				"SETTLEMENT_ADMIN_ADDR=:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces",
				"SETTLEMENT_SHUTDOWN_TIMEOUT=3s",
				"SETTLEMENT_POSTGRES_DSN=" + dsnOfTheTest,
				"SETTLEMENT_POSTGRES_POOL_MAX_CONNS=7",
				"SETTLEMENT_KAFKA_BROKERS=kafka-1:9092,kafka-2:9092",
				"SETTLEMENT_BATCH_SIZE=50",
				"SETTLEMENT_RESULT_HANDLERS=1",
				"SETTLEMENT_BET_HANDLERS=3",
			},
			want: settlement.Config{
				AdminAddr:            ":9000",
				TracesEndpoint:       "http://collector:4318/v1/traces",
				ShutdownTimeout:      3 * time.Second,
				PostgresDSN:          dsnOfTheTest,
				PostgresPoolMaxConns: 7,
				KafkaBrokers:         []string{"kafka-1:9092", "kafka-2:9092"},
				BatchSize:            50,
				ResultHandlers:       1,
				BetHandlers:          3,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[settlement.Config](tt.environ)
			if tt.wantInErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
					t.Fatalf("ConfigFromEnv error = %v, want one with %s", err, tt.wantInErr)
				}
				if strings.Contains(err.Error(), "secret") {
					t.Errorf("the error shows the connection string: %q", err.Error())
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

// The defaults in the code are the values .env.example writes down.
func TestConfigFromEnv_envExample(t *testing.T) {
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	var environ []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "SETTLEMENT_") || strings.HasPrefix(line, "OTEL_") {
			environ = append(environ, line)
		}
	}
	got, err := svc.ConfigFromEnv[settlement.Config](environ)
	if err != nil {
		t.Fatal(err)
	}
	want := defaultConfig
	want.PostgresDSN = got.PostgresDSN
	if !reflect.DeepEqual(got, want) {
		t.Errorf(".env.example gives %+v, the defaults are %+v", got, want)
	}
}
