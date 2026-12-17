package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
)

func main() {
	// os.Exit skips deferred calls, so everything that has to be undone is
	// undone inside realMain.
	os.Exit(realMain())
}

// onOff parses an on/off flag. Anything else is an error, so a typo cannot
// flip the run.
func onOff(name, value string) (bool, error) {
	switch value {
	case "on":
		return true, nil
	case "off":
		return false, nil
	}
	return false, fmt.Errorf("-%s is %q, want on or off", name, value)
}

func realMain() int {
	logger := log.New(os.Stdout, "load: ", 0)
	cfg, err := parseConfig()
	if err != nil {
		logger.Print(err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()

	passed, err := run(ctx, cfg, logger)
	if err != nil {
		logger.Print(err)
		return 1
	}
	if !passed {
		return 1
	}
	return 0
}

// parseConfig reads the run's settings: connection strings and secrets
// from the environment `make load` passes, the rest from the flags.
func parseConfig() (chain.Config, error) {
	cfg := configFromEnv()
	bindProcessFlags(&cfg)
	bindStandFlags(&cfg)
	e2e := flag.String("e2e", "pnpm --dir web run e2e", "command of the end-to-end tests of a profile that has them")
	withSite := flag.String("with-site", "on", "on: run the site and its page load with the bets; off: run neither and skip the site budgets")
	flag.Parse()
	cfg.E2ECommand = strings.Fields(*e2e)
	on, err := onOff("with-site", *withSite)
	if err != nil {
		return cfg, err
	}
	cfg.WithoutSite = !on
	if flag.NArg() > 0 {
		return cfg, fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	return cfg, nil
}

// configFromEnv is the config before the flags: the fixed cadences and
// what the environment holds.
func configFromEnv() chain.Config {
	return chain.Config{
		SampleEvery:         measure.SampleEvery,
		ReconcileEvery:      reconcileEvery,
		LineRemoveAfter:     lineRemoveAfter,
		CatalogSyncEvery:    catalogSyncEvery,
		ServiceDSN:          os.Getenv(chain.ServiceDSNVariable),
		WorkerDSN:           os.Getenv(chain.WorkerDSNVariable),
		WalletSettlementDSN: os.Getenv(chain.WalletSettlementDSNVariable),
		SettlementDSN:       os.Getenv(chain.SettlementDSNVariable),
		LoadDSN:             os.Getenv(chain.LoadDSNVariable),
		StatsDSN:            os.Getenv(measure.StatsDSNVariable),
		RedisPassword:       os.Getenv(measure.RedisPasswordVariable),
		LineRedisPassword:   os.Getenv(chain.LineRedisPasswordVariable),
		LineNamesTTL:        os.Getenv(chain.LineNamesTTLVariable),
		KeycloakSecret:      os.Getenv(chain.KeycloakSecretVariable),
		BFFRedisPassword:    os.Getenv(chain.BFFRedisPasswordVariable),
		TicketKey:           os.Getenv(chain.TicketKeyVariable),
		PlayerDSN:           os.Getenv(chain.PlayerDSNVariable),
		PlayerMasterKey:     os.Getenv(chain.PlayerMasterKeyVariable),
		PlayerIndexKey:      os.Getenv(chain.PlayerIndexKeyVariable),
		RealmAdminSecret:    os.Getenv(chain.RealmAdminSecretVariable),
		RealmSigninSecret:   os.Getenv(chain.RealmSigninSecretVariable),
		RealmStaffSecret:    os.Getenv(chain.RealmStaffSecretVariable),
		CanaryDSN:           os.Getenv(canary.DSNVariable),
	}
}

// bindProcessFlags binds the flags of the programs the run starts and the
// addresses they serve on. Most listen on every interface: the stand's
// Prometheus scrapes them from a container, and on Linux reaches the host
// through the bridge gateway, where a service bound to 127.0.0.1 does not
// listen (deploy/compose/prometheus.yaml).
func bindProcessFlags(cfg *chain.Config) {
	flag.StringVar(&cfg.Profile, "profile", "smoke", "profile of the budgets file to run: smoke, soak, soak-ci, e2e or demo")
	flag.StringVar(&cfg.BudgetsPath, "budgets", "load/healthz.budgets.json", "file with the profiles and their budgets")
	flag.StringVar(&cfg.ScriptPath, "script", "load/healthz.js", "k6 scenario")
	flag.StringVar(&cfg.ServicePath, "service", "bin/wallet", "wallet-service binary")
	flag.StringVar(&cfg.ServiceAddr, "service-addr", "0.0.0.0:8081", "address the service is started on")
	flag.StringVar(&cfg.ServiceGRPCAddr, "service-grpc-addr", "127.0.0.1:9081", "address the gRPC API of the service is started on")
	flag.StringVar(&cfg.LinePath, "line", "bin/line", "line-service binary")
	flag.StringVar(&cfg.LineAddr, "line-addr", "0.0.0.0:8082", "address line-service is started on")
	flag.StringVar(&cfg.FeedPath, "feed", "bin/feed-simulator", "feed-simulator binary")
	flag.StringVar(&cfg.FeedAddr, "feed-addr", "0.0.0.0:8083", "address feed-simulator is started on")
	flag.StringVar(&cfg.BFFPath, "bff", "bin/bff", "BFF binary")
	flag.StringVar(&cfg.BFFAddr, "bff-addr", "127.0.0.1:8084", "address the API of BFF is started on")
	flag.StringVar(&cfg.BFFAdminAddr, "bff-admin-addr", "0.0.0.0:8085", "address /healthz and /metrics of BFF are started on")
	flag.StringVar(&cfg.RealtimePath, "realtime", "bin/realtime", "realtime-service binary")
	flag.StringVar(&cfg.RealtimeAddr, "realtime-addr", "127.0.0.1:8086", "address the WebSocket of realtime-service is started on")
	flag.StringVar(&cfg.RealtimeAdminAddr, "realtime-admin-addr", "0.0.0.0:8087", "address /healthz and /metrics of realtime-service are started on")
	flag.StringVar(&cfg.RealtimeOrigins, "realtime-origins", "http://localhost:5173", "origins realtime-service allows; its clients in the run send none")
	flag.StringVar(&cfg.SettlementPath, "settlement", "bin/settlement", "settlement-service binary")
	flag.StringVar(&cfg.SettlementAddr, "settlement-addr", "0.0.0.0:8088", "address /healthz and /metrics of settlement-service are started on")
	flag.StringVar(&cfg.PlayerPath, "player", "bin/player", "player-service binary")
	flag.StringVar(&cfg.PlayerAddr, "player-addr", "0.0.0.0:8089", "address /healthz and /metrics of player-service are started on")
	flag.StringVar(&cfg.PlayerGRPCAddr, "player-grpc-addr", "127.0.0.1:9089", "address the gRPC API of player-service is started on")
}

// bindStandFlags binds the flags for the stand the run uses, k6 and the
// reports.
func bindStandFlags(cfg *chain.Config) {
	flag.StringVar(&cfg.SpansDir, "spans", "load/reports/spans", "directory the Collector writes every span to, which the canary searches")
	flag.StringVar(&cfg.KeycloakURL, "keycloak", "http://localhost:8080", "Keycloak of the stand, where a run makes its brand and its users")
	flag.StringVar(&cfg.ComposeFile, "compose-file", "deploy/compose/compose.yaml", "compose file of the stand, whose Keycloak the canary reads")
	flag.StringVar(&cfg.EnvFile, "env-file", ".env", "env file of the stand")
	flag.StringVar(&cfg.RedisAddr, "redis", "localhost:6379", "address of the shared Redis of the stand")
	flag.StringVar(&cfg.RedisUser, "redis-user", "line_load", "ACL user of Redis the harness reads the catalog as")
	flag.IntVar(&cfg.RedisPoolSize, "redis-pool", 2, "connections to Redis the harness may open")
	flag.StringVar(&cfg.K6Path, "k6", "bin/k6", "k6 binary")
	flag.StringVar(&cfg.TracesEndpoint, "traces-endpoint", "http://localhost:4318/v1/traces", "Collector endpoint the service exports spans to")
	flag.StringVar(&cfg.CollectorHealthURL, "collector-health", "http://127.0.0.1:13133/", "health endpoint of the Collector of the stand")
	flag.StringVar(&cfg.KafkaBroker, "kafka", "localhost:9092", "address of the Kafka of the stand")
	flag.StringVar(&cfg.ReportsDir, "reports", "load/reports", "directory the report and the logs are written to")
	flag.StringVar(&cfg.NodePath, "node", "node", "Node, which runs the server of the site")
	flag.StringVar(&cfg.SitePath, "site", "web/site/server/main.ts", "server of the site, after `pnpm --dir web/site run build`")
	flag.StringVar(&cfg.SiteAddr, "site-addr", "0.0.0.0:8090", "address the pages of the site are started on")
	flag.StringVar(&cfg.SiteAdminAddr, "site-admin-addr", "0.0.0.0:8091", "address /healthz and /metrics of the site are started on")
	flag.StringVar(&cfg.ProxyURL, "proxy", "http://127.0.0.1:8000", "web-proxy of the stand")
}
