package main

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/load"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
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

// The load starts only once k6 has asked the site's pages for the whole
// warm-up; a warm-up whose k6 failed, got a 5xx or hung, or whose site
// exited, leaves no run to judge. The stand-in k6 waits the DURATION it is
// given, and the stand-in service plays the site.
func TestWarmUpSite(t *testing.T) {
	const warmup = 300 * time.Millisecond
	const cleanPages = `{"pages": 6, "server_errors": 0, "ttfb_ms": {"p50": 5, "p95": 9, "p99": 12, "worst": 20}}`
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("path of the test binary: %v", err)
	}

	tests := []struct {
		name   string
		warmup time.Duration
		// env is k6's and the site's, siteEnv the site's alone; slack
		// replaces k6Slack when set.
		env         map[string]string
		siteEnv     []string
		slack       time.Duration
		interrupted bool
		// wantErr is a part of the expected error; empty means none.
		wantErr string
	}{
		{name: "a clean warm-up", warmup: warmup, env: map[string]string{k6SummaryEnv: cleanPages}},
		{name: "no warm-up", env: map[string]string{k6SummaryEnv: cleanPages}},
		{
			name:    "a page answered 5xx",
			warmup:  warmup,
			env:     map[string]string{k6SummaryEnv: `{"pages": 6, "server_errors": 1, "ttfb_ms": {}}`},
			wantErr: "the site answered 1 of the 6 pages of its warm-up with a 5xx",
		},
		{name: "k6 failed", warmup: warmup, env: map[string]string{k6ExitCodeEnv: "107"}, wantErr: "k6 failed to warm the site up: exit status 107"},
		{
			name:    "k6 hung",
			warmup:  warmup,
			env:     map[string]string{k6SummaryEnv: cleanPages, k6HangEnv: "1"},
			slack:   100 * time.Millisecond,
			wantErr: "k6 was still warming the site up 100ms after the warm-up should have ended",
		},
		{
			name:    "the site exited",
			warmup:  time.Minute,
			env:     map[string]string{k6SummaryEnv: cleanPages},
			siteEnv: []string{serviceExitAfterEnv + "=100ms"},
			wantErr: "the site exited during its warm-up: exit status 3",
		},
		{
			name:        "an interrupt",
			warmup:      time.Minute,
			env:         map[string]string{k6SummaryEnv: cleanPages},
			interrupted: true,
			wantErr:     "the run was interrupted while k6 warmed the site up",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(childEnv, "1")
			// A binary built with the race detector otherwise sleeps for a
			// second before it exits.
			t.Setenv("GORACE", "atexit_sleep_ms=0")
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			dir := t.TempDir()
			siteEnv := append(os.Environ(), "WALLET_HTTP_ADDR="+soaktest.FreeAddr(t))
			site, err := chain.StartChild(filepath.Join(dir, "site.log"), chain.StopGrace, false, append(siteEnv, tt.siteEnv...), self)
			if err != nil {
				t.Fatalf("start the site: %v", err)
			}
			t.Cleanup(site.Halt)
			r := &runner{
				cfg:    chain.Config{K6Path: self, ScriptPath: filepath.Join(dir, "healthz.js")},
				p:      profile.Profile{SiteRate: 20, SiteWarmup: profile.Duration(tt.warmup)},
				logger: log.New(io.Discard, "", 0),
				files:  runFiles{warmupLog: filepath.Join(dir, "site-warmup-k6.log"), warmupPages: filepath.Join(dir, "site-warmup-k6.json")},
				site:   &chain.Site{Child: site, Log: filepath.Join(dir, "site.log")},
				slack:  k6Slack,
			}
			if tt.slack > 0 {
				r.slack = tt.slack
			}
			defer r.cleanUp()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.interrupted {
				cancel()
			}

			started := time.Now()
			err = r.warmUpSite(ctx)
			elapsed := time.Since(started)
			switch {
			case tt.wantErr != "":
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("warmUpSite error = %v, want it to contain %q", err, tt.wantErr)
				}
				if tt.interrupted && !errors.Is(err, harness.ErrInterrupted) {
					t.Errorf("warmUpSite error = %v, want an interrupt", err)
				}
			case err != nil:
				t.Fatalf("warmUpSite: %v", err)
			case elapsed < tt.warmup:
				t.Errorf("warmUpSite returned after %s, before the warm-up of %s ended", elapsed, tt.warmup)
			}
			if _, statErr := os.Stat(r.files.warmupLog); (tt.warmup > 0) != (statErr == nil) {
				t.Errorf("the log of k6 of the warm-up: %v, want it written only with a warm-up", statErr)
			}
		})
	}
}
