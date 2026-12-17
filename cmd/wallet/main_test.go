package main

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/wallet"
	"github.com/MoloF/pocketbook/pkg/svc"
)

// dsnOfTheTest and workerDSNOfTheTest are connection strings for the tests
// that only read the configuration: nothing connects by them.
const (
	dsnOfTheTest           = "postgres://wallet:secret@db.example:5432/pocketbook"
	workerDSNOfTheTest     = "postgres://wallet:secret@db.example:6432/wallet_worker"
	settlementDSNOfTheTest = "postgres://wallet:secret@db.example:6432/wallet_settlement"
)

// theDSNs set the three connection strings and nothing else.
var theDSNs = []string{
	"WALLET_POSTGRES_DSN=" + dsnOfTheTest,
	"WALLET_WORKER_POSTGRES_DSN=" + workerDSNOfTheTest,
	"WALLET_SETTLEMENT_POSTGRES_DSN=" + settlementDSNOfTheTest,
}

// withDSNs is theDSNs and more variables.
func withDSNs(variables ...string) []string {
	return append(append([]string{}, theDSNs...), variables...)
}

// defaultConfig is what the service runs with when the connection strings
// are the only variables set: the values of .env.example. The connection
// strings have no default.
var defaultConfig = wallet.Config{
	HTTPAddr:                       "127.0.0.1:8081",
	GRPCAddr:                       "127.0.0.1:9081",
	TracesEndpoint:                 "http://localhost:4318/v1/traces",
	ShutdownTimeout:                10 * time.Second,
	PostgresDSN:                    dsnOfTheTest,
	PostgresPoolMaxConns:           10,
	WorkerPostgresDSN:              workerDSNOfTheTest,
	WorkerPostgresPoolMaxConns:     4,
	SettlementPostgresDSN:          settlementDSNOfTheTest,
	SettlementPostgresPoolMaxConns: 4,
	ReconcileInterval:              time.Minute,
	ReconcileTimeout:               30 * time.Second,
	KafkaBrokers:                   []string{"localhost:9092"},
	Currencies:                     []string{"USD", "EUR", "USDT"},
	StakeMin:                       "1",
	StakeMax:                       "1000",
	LineStaleAfter:                 5 * time.Second,
	IdempotencyWait:                100 * time.Millisecond,
	IdempotencyTTL:                 24 * time.Hour,
	GRPCDefaultTimeout:             5 * time.Second,
	GRPCMaxConcurrentStreams:       64,
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name string
		// environ is the whole environment the configuration is read from.
		environ []string
		want    wallet.Config
		wantErr bool
		// wantInErr are the parts the text of the error has to contain.
		wantInErr []string
	}{
		{
			name:    "the connection strings alone keep the defaults",
			environ: theDSNs,
			want:    defaultConfig,
		},
		{
			name: "empty values keep the defaults",
			environ: withDSNs(
				"WALLET_HTTP_ADDR=",
				"WALLET_GRPC_ADDR=",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=",
				"WALLET_SHUTDOWN_TIMEOUT=",
				"WALLET_POSTGRES_POOL_MAX_CONNS=",
				"WALLET_WORKER_POSTGRES_POOL_MAX_CONNS=",
				"WALLET_RECONCILE_INTERVAL=",
				"WALLET_RECONCILE_TIMEOUT=",
				"WALLET_KAFKA_BROKERS=",
				"WALLET_CURRENCIES=",
				"WALLET_STAKE_MIN=",
				"WALLET_STAKE_MAX=",
				"WALLET_LINE_STALE_AFTER=",
				"WALLET_IDEMPOTENCY_WAIT=",
				"WALLET_IDEMPOTENCY_TTL=",
				"WALLET_GRPC_DEFAULT_TIMEOUT=",
				"WALLET_GRPC_MAX_CONCURRENT_STREAMS=",
			),
			want: defaultConfig,
		},
		{
			name: "every variable set",
			environ: []string{
				"WALLET_HTTP_ADDR=:9000",
				"WALLET_GRPC_ADDR=:9001",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces",
				"WALLET_SHUTDOWN_TIMEOUT=2s500ms",
				"WALLET_POSTGRES_DSN=host=db user=wallet password=secret dbname=pocketbook",
				"WALLET_POSTGRES_POOL_MAX_CONNS=3",
				"WALLET_WORKER_POSTGRES_DSN=host=db user=wallet password=secret dbname=wallet_worker",
				"WALLET_WORKER_POSTGRES_POOL_MAX_CONNS=2",
				"WALLET_SETTLEMENT_POSTGRES_DSN=host=db user=wallet password=secret dbname=wallet_settlement",
				"WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS=3",
				"WALLET_RECONCILE_INTERVAL=5s",
				"WALLET_RECONCILE_TIMEOUT=2s",
				"WALLET_KAFKA_BROKERS=kafka-1:9092,kafka-2:9092",
				"WALLET_CURRENCIES=EUR",
				"WALLET_STAKE_MIN=0.5",
				"WALLET_STAKE_MAX=500",
				"WALLET_LINE_STALE_AFTER=3s",
				"WALLET_IDEMPOTENCY_WAIT=250ms",
				"WALLET_IDEMPOTENCY_TTL=1h",
				"WALLET_GRPC_DEFAULT_TIMEOUT=2s",
				"WALLET_GRPC_MAX_CONCURRENT_STREAMS=8",
			},
			want: wallet.Config{
				HTTPAddr:                       ":9000",
				GRPCAddr:                       ":9001",
				TracesEndpoint:                 "http://collector:4318/v1/traces",
				ShutdownTimeout:                2500 * time.Millisecond,
				PostgresDSN:                    "host=db user=wallet password=secret dbname=pocketbook",
				PostgresPoolMaxConns:           3,
				WorkerPostgresDSN:              "host=db user=wallet password=secret dbname=wallet_worker",
				WorkerPostgresPoolMaxConns:     2,
				SettlementPostgresDSN:          "host=db user=wallet password=secret dbname=wallet_settlement",
				SettlementPostgresPoolMaxConns: 3,
				ReconcileInterval:              5 * time.Second,
				ReconcileTimeout:               2 * time.Second,
				KafkaBrokers:                   []string{"kafka-1:9092", "kafka-2:9092"},
				Currencies:                     []string{"EUR"},
				StakeMin:                       "0.5",
				StakeMax:                       "500",
				LineStaleAfter:                 3 * time.Second,
				IdempotencyWait:                250 * time.Millisecond,
				IdempotencyTTL:                 time.Hour,
				GRPCDefaultTimeout:             2 * time.Second,
				GRPCMaxConcurrentStreams:       8,
			},
		},
		{
			// A value is everything after the first "=" of its line, and a
			// "$" in it refers to nothing: HOST stays unread.
			name: "values are taken as they are",
			environ: []string{
				"HOST=collector",
				"WALLET_HTTP_ADDR=$HOST:9000",
				"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://${HOST}:4318/v1/traces?tenant=a=b",
				"WALLET_POSTGRES_DSN=postgres://wallet:pa$$=word@$HOST/pocketbook?sslmode=disable",
				"WALLET_WORKER_POSTGRES_DSN=postgres://wallet:pa$$=word@$HOST/wallet_worker?sslmode=disable",
				"WALLET_SETTLEMENT_POSTGRES_DSN=" + settlementDSNOfTheTest,
			},
			want: func() wallet.Config {
				cfg := defaultConfig
				cfg.HTTPAddr = "$HOST:9000"
				cfg.TracesEndpoint = "http://${HOST}:4318/v1/traces?tenant=a=b"
				cfg.PostgresDSN = "postgres://wallet:pa$$=word@$HOST/pocketbook?sslmode=disable"
				cfg.WorkerPostgresDSN = "postgres://wallet:pa$$=word@$HOST/wallet_worker?sslmode=disable"
				return cfg
			}(),
		},
		{
			// The three variables without a default: the error names them.
			name:      "no connection string",
			environ:   []string{},
			wantErr:   true,
			wantInErr: []string{`"WALLET_POSTGRES_DSN"`, `"WALLET_WORKER_POSTGRES_DSN"`, `"WALLET_SETTLEMENT_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			name:      "empty connection string",
			environ:   []string{"WALLET_POSTGRES_DSN=", "WALLET_WORKER_POSTGRES_DSN=" + workerDSNOfTheTest, "WALLET_SETTLEMENT_POSTGRES_DSN=" + settlementDSNOfTheTest},
			wantErr:   true,
			wantInErr: []string{`"WALLET_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			name:      "no connection string of the background",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_SETTLEMENT_POSTGRES_DSN=" + settlementDSNOfTheTest},
			wantErr:   true,
			wantInErr: []string{`"WALLET_WORKER_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			name:      "no connection string of the settlements",
			environ:   []string{"WALLET_POSTGRES_DSN=" + dsnOfTheTest, "WALLET_WORKER_POSTGRES_DSN=" + workerDSNOfTheTest},
			wantErr:   true,
			wantInErr: []string{`"WALLET_SETTLEMENT_POSTGRES_DSN"`, "should not be empty"},
		},
		{
			name:      "zero pool size of the settlements",
			environ:   withDSNs("WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS=0"),
			wantErr:   true,
			wantInErr: []string{"WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS: must be at least 2"},
		},
		{
			name:      "zero pool size of the background",
			environ:   withDSNs("WALLET_WORKER_POSTGRES_POOL_MAX_CONNS=0"),
			wantErr:   true,
			wantInErr: []string{"WALLET_WORKER_POSTGRES_POOL_MAX_CONNS: must be positive"},
		},
		{
			name:      "a stake bound that is not a number",
			environ:   withDSNs("WALLET_STAKE_MIN=one"),
			wantErr:   true,
			wantInErr: []string{"WALLET_STAKE_MIN"},
		},
		{
			name:      "stake bounds the wrong way round",
			environ:   withDSNs("WALLET_STAKE_MIN=10", "WALLET_STAKE_MAX=5"),
			wantErr:   true,
			wantInErr: []string{"stake max: must not be below the min"},
		},
		{
			name:      "a currency longer than the ledger takes",
			environ:   withDSNs("WALLET_CURRENCIES=USD,DOLLARSUS"),
			wantErr:   true,
			wantInErr: []string{"currencies"},
		},
		{
			name:      "zero line staleness",
			environ:   withDSNs("WALLET_LINE_STALE_AFTER=0s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_LINE_STALE_AFTER: must be positive"},
		},
		{
			name:      "no default deadline of a call",
			environ:   withDSNs("WALLET_GRPC_DEFAULT_TIMEOUT=0s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_GRPC_DEFAULT_TIMEOUT: must be positive"},
		},
		{
			name:      "an idempotency wait below a millisecond",
			environ:   withDSNs("WALLET_IDEMPOTENCY_WAIT=10us"),
			wantErr:   true,
			wantInErr: []string{"WALLET_IDEMPOTENCY_WAIT", "at least 1ms"},
		},
		{
			// The library reports the field of wallet.Config, not the variable,
			// next to the value it could not read.
			name:      "timeout that is not a duration",
			environ:   withDSNs("WALLET_SHUTDOWN_TIMEOUT=ten seconds"),
			wantErr:   true,
			wantInErr: []string{"ShutdownTimeout", `"ten seconds"`},
		},
		{
			name:    "timeout without a unit",
			environ: withDSNs("WALLET_SHUTDOWN_TIMEOUT=10"),
			wantErr: true,
		},
		{
			name:      "zero timeout",
			environ:   withDSNs("WALLET_SHUTDOWN_TIMEOUT=0s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "negative timeout",
			environ:   withDSNs("WALLET_SHUTDOWN_TIMEOUT=-1s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_SHUTDOWN_TIMEOUT: must be positive"},
		},
		{
			name:      "reconcile interval that is not a duration",
			environ:   withDSNs("WALLET_RECONCILE_INTERVAL=every minute"),
			wantErr:   true,
			wantInErr: []string{"ReconcileInterval", `"every minute"`},
		},
		{
			name:      "zero reconcile interval",
			environ:   withDSNs("WALLET_RECONCILE_INTERVAL=0s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_INTERVAL: must be positive"},
		},
		{
			name:      "negative reconcile interval",
			environ:   withDSNs("WALLET_RECONCILE_INTERVAL=-1m"),
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_INTERVAL: must be positive"},
		},
		{
			name:      "zero reconcile timeout",
			environ:   withDSNs("WALLET_RECONCILE_TIMEOUT=0s"),
			wantErr:   true,
			wantInErr: []string{"WALLET_RECONCILE_TIMEOUT: must be positive"},
		},
		{
			name:      "pool size that is not a number",
			environ:   withDSNs("WALLET_POSTGRES_POOL_MAX_CONNS=ten"),
			wantErr:   true,
			wantInErr: []string{"PostgresPoolMaxConns", `"ten"`},
		},
		{
			name:      "zero pool size",
			environ:   withDSNs("WALLET_POSTGRES_POOL_MAX_CONNS=0"),
			wantErr:   true,
			wantInErr: []string{"WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		},
		{
			name:      "negative pool size",
			environ:   withDSNs("WALLET_POSTGRES_POOL_MAX_CONNS=-1"),
			wantErr:   true,
			wantInErr: []string{"WALLET_POSTGRES_POOL_MAX_CONNS: must be positive"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := svc.ConfigFromEnv[wallet.Config](tt.environ)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ConfigFromEnv error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ConfigFromEnv = %+v, want %+v", got, tt.want)
			}
			for _, part := range tt.wantInErr {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("ConfigFromEnv error = %q, want it to contain %s", err.Error(), part)
				}
			}
			// Whatever is wrong with the configuration, the error does not
			// quote the connection string.
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Errorf("ConfigFromEnv error shows the connection string: %q", err.Error())
			}
		})
	}
}

// The configuration comes from the list given to ConfigFromEnv and from
// nowhere else. An empty list is the case to guard: the library behind
// ConfigFromEnv reads the environment of the process when it is given no
// environment of its own.
func TestConfigFromEnv_onlyItsArgument(t *testing.T) {
	// Valid values that are not the defaults: read by mistake, they would
	// show in the result instead of failing it.
	t.Setenv("WALLET_HTTP_ADDR", "127.0.0.1:9999")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://process-environment:4318/v1/traces")
	t.Setenv("WALLET_SHUTDOWN_TIMEOUT", "42s")
	t.Setenv("WALLET_POSTGRES_DSN", "postgres://process-environment/pocketbook")
	t.Setenv("WALLET_POSTGRES_POOL_MAX_CONNS", "42")
	t.Setenv("WALLET_WORKER_POSTGRES_DSN", "postgres://process-environment/wallet_worker")
	t.Setenv("WALLET_WORKER_POSTGRES_POOL_MAX_CONNS", "42")
	t.Setenv("WALLET_SETTLEMENT_POSTGRES_DSN", "postgres://process-environment/wallet_settlement")
	t.Setenv("WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS", "42")
	t.Setenv("WALLET_RECONCILE_INTERVAL", "42m")
	t.Setenv("WALLET_RECONCILE_TIMEOUT", "42s")
	t.Setenv("WALLET_KAFKA_BROKERS", "process-environment:9092")
	t.Setenv("WALLET_CURRENCIES", "GBP")

	// The connection string has no default to fall back to: with a list
	// that does not set it, the only way to a configuration is the
	// environment of the process.
	for _, tt := range []struct {
		name    string
		environ []string
	}{
		{name: "nil list", environ: nil},
		{name: "empty list", environ: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := svc.ConfigFromEnv[wallet.Config](tt.environ); err == nil {
				t.Errorf("ConfigFromEnv = %+v, want an error: the environment of the process must not be read", got)
			}
		})
	}

	t.Run("list with the connection strings alone", func(t *testing.T) {
		got, err := svc.ConfigFromEnv[wallet.Config](theDSNs)
		if err != nil {
			t.Fatalf("ConfigFromEnv: %v", err)
		}
		if !reflect.DeepEqual(got, defaultConfig) {
			t.Errorf("ConfigFromEnv = %+v, want the defaults %+v: the environment of the process must not be read", got, defaultConfig)
		}
	})
}
