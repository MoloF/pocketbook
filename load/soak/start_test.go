package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// Every child gets the secrets it needs and no other: a password or a
// connection string is not handed to a process that has no use for it. The
// harness's own Redis password stays with the harness.
func TestChildEnv_secrets(t *testing.T) {
	// The harness's environment holds every secret, as `make load` hands it
	// over.
	for _, variable := range chain.SecretVariables {
		t.Setenv(variable, "from-the-environment")
	}
	cfg := chain.Config{
		ServiceDSN:          "postgres://wallet:given@db/wallet",
		WorkerDSN:           "postgres://wallet:given@db/wallet_worker",
		WalletSettlementDSN: "postgres://wallet:given@db/wallet_settlement",
		SettlementDSN:       "postgres://settlement:given@db/settlement",
		SettlementAddr:      "0.0.0.0:8088",
		LineRedisPassword:   "the-password-of-line",
		LineNamesTTL:        "6h",
		RedisPassword:       "the-password-of-the-load",
		ServiceAddr:         "0.0.0.0:8081",
		LineAddr:            "0.0.0.0:8082",
		FeedAddr:            "0.0.0.0:8083",
		KafkaBroker:         "localhost:9092",
		LineRemoveAfter:     30 * time.Second,
		CatalogSyncEvery:    time.Second,
	}
	p := profile.Profile{FeedRate: 100, ResultCorrectionShare: 0.05}

	tests := []struct {
		name string
		env  []string
		// want are the variables the child must have, with their values;
		// wantAbsent those it must not have at all.
		want       map[string]string
		wantAbsent []string
	}{
		{
			name: "wallet-service: its three connection strings",
			env:  chain.ServiceEnv(cfg),
			want: map[string]string{
				chain.ServiceDSNVariable:          cfg.ServiceDSN,
				chain.WorkerDSNVariable:           cfg.WorkerDSN,
				chain.WalletSettlementDSNVariable: cfg.WalletSettlementDSN,
				"WALLET_HTTP_ADDR":                cfg.ServiceAddr,
			},
			wantAbsent: []string{chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable, chain.LineRedisPasswordVariable, measure.RedisPasswordVariable},
		},
		{
			name: "settlement-service: its own connection string",
			env:  chain.SettlementEnv(cfg),
			want: map[string]string{
				chain.SettlementDSNVariable:   cfg.SettlementDSN,
				"SETTLEMENT_ADMIN_ADDR":       cfg.SettlementAddr,
				"SETTLEMENT_KAFKA_BROKERS":    cfg.KafkaBroker,
				"SETTLEMENT_SHUTDOWN_TIMEOUT": chain.ServiceShutdown.String(),
			},
			wantAbsent: []string{
				chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable,
				chain.LineRedisPasswordVariable, measure.RedisPasswordVariable, chain.KeycloakSecretVariable, chain.BFFRedisPasswordVariable, chain.TicketKeyVariable,
			},
		},
		{
			name: "line-service: the password of its user of Redis",
			env:  chain.LineEnv(cfg),
			want: map[string]string{
				chain.LineRedisPasswordVariable: cfg.LineRedisPassword,
				chain.LineNamesTTLVariable:      "6h",
				"LINE_HTTP_ADDR":                cfg.LineAddr,
				"LINE_KAFKA_BROKERS":            cfg.KafkaBroker,
				"LINE_REMOVE_AFTER":             "30s",
				"LINE_CATALOG_SYNC_INTERVAL":    "1s",
				"LINE_SHUTDOWN_TIMEOUT":         chain.ServiceShutdown.String(),
			},
			wantAbsent: []string{chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable, measure.RedisPasswordVariable},
		},
		{
			name: "feed-simulator: no secret at all, and the scenario of the run",
			env:  chain.FeedEnv(cfg, p, 7),
			want: map[string]string{
				"FEED_SEED":                    "7",
				"FEED_RATE":                    "100",
				"FEED_RESULT_CORRECTION_SHARE": "0.05",
				"FEED_RESULT_CORRECTION_DELAY": "10s",
				"FEED_HTTP_ADDR":               cfg.FeedAddr,
				"FEED_KAFKA_BROKERS":           cfg.KafkaBroker,
			},
			wantAbsent: []string{
				chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable,
				chain.LineRedisPasswordVariable, measure.RedisPasswordVariable,
			},
		},
		{
			name: "k6: nothing but the requests it sends",
			env:  load.K6Env(os.Environ()),
			wantAbsent: []string{
				chain.ServiceDSNVariable, chain.WorkerDSNVariable, chain.WalletSettlementDSNVariable, chain.LoadDSNVariable, measure.StatsDSNVariable, chain.SettlementDSNVariable,
				chain.LineRedisPasswordVariable, measure.RedisPasswordVariable,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, want := range tt.want {
				if got, set := lastValueOf(tt.env, name); !set || got != want {
					t.Errorf("%s = %q (set: %v), want %q", name, got, set, want)
				}
			}
			for _, name := range tt.wantAbsent {
				if got, set := lastValueOf(tt.env, name); set {
					t.Errorf("the child gets %s = %q, want it left out", name, got)
				}
			}
		})
	}
}

// lastValueOf is the value a list of KEY=value strings gives a variable:
// the last one, as a process's environment takes it.
func lastValueOf(environ []string, name string) (value string, set bool) {
	for _, entry := range environ {
		if key, found, _ := strings.Cut(entry, "="); key == name {
			value, set = found, true
		}
	}
	return value, set
}
