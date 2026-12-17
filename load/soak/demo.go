package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// demoProcess is a process the demo started and stops.
type demoProcess struct {
	name, log string
	child     *child
}

// demoStaff are the staff users of the stand's realm
// (deploy/compose/keycloak/pocketbook-realm.json), by brand.
var demoStaff = []struct{ brand, users string }{
	{"Brand A", "support-a, finance-a, admin-a"},
	{"Brand B", "support-b, finance-b, admin-b"},
}

// staffPasswordVariable names where the stand sets the staff's password; the
// demo prints its name, never its value.
const staffPasswordVariable = "KEYCLOAK_TEST_USER_PASSWORD"

// demo runs the whole system for a person to try by hand (`make demo`):
// the feed paced for people, every service, BFF in its dev profile with the
// test top-up, and the site behind the stand's web-proxy, which serves the
// back-office build too. Nothing loads it and nothing is judged. It runs
// until it is interrupted, then stops everything it started in reverse
// order; a process that exits on its own ends it with an error.
func demo(ctx context.Context, cfg config, p profile, logger *log.Logger) error {
	for _, needed := range []struct{ value, variable string }{
		{cfg.ServiceDSN, serviceDSNVariable},
		{cfg.WorkerDSN, workerDSNVariable},
		{cfg.WalletSettlementDSN, walletSettlementDSNVariable},
		{cfg.SettlementDSN, settlementDSNVariable},
		{cfg.LineRedisPassword, lineRedisPasswordVariable},
		{cfg.RedisPassword, redisPasswordVariable},
		{cfg.LineNamesTTL, lineNamesTTLVariable},
		{cfg.KeycloakSecret, keycloakSecretVariable},
		{cfg.BFFRedisPassword, bffRedisPasswordVariable},
		{cfg.TicketKey, ticketKeyVariable},
		{cfg.RealmAdminSecret, realmAdminSecretVariable},
		{cfg.RealmSigninSecret, realmSigninSecretVariable},
		{cfg.RealmStaffSecret, realmStaffSecretVariable},
		{cfg.PlayerDSN, playerDSNVariable},
		{cfg.PlayerMasterKey, playerMasterKeyVariable},
		{cfg.PlayerIndexKey, playerIndexKeyVariable},
	} {
		if needed.value == "" {
			return fmt.Errorf("the demo needs %s: `make demo` takes it from .env", needed.variable)
		}
	}

	client := newClient()
	defer client.CloseIdleConnections()
	if err := answers(ctx, client, cfg.CollectorHealthURL); err != nil {
		return fmt.Errorf("the stand is not up, run `make up` first: its Collector does not answer: %w", err)
	}
	for _, addr := range []struct{ name, addr string }{
		{walletProcess, cfg.ServiceAddr}, {lineProcess, cfg.LineAddr}, {feedProcess, cfg.FeedAddr},
		{bffProcess, cfg.BFFAdminAddr}, {playerProcess, cfg.PlayerAddr}, {settlementProcess, cfg.SettlementAddr},
	} {
		base, err := localURL(addr.addr)
		if err != nil {
			return err
		}
		if answers(ctx, client, base+"/healthz") == nil {
			return fmt.Errorf("something already answers at %s: stop the %s running there", base, addr.name)
		}
	}
	if err := os.MkdirAll(cfg.ReportsDir, 0o750); err != nil {
		return fmt.Errorf("create the directory of the logs: %w", err)
	}
	base := filepath.Join(cfg.ReportsDir, "demo-"+time.Now().UTC().Format("20060102T150405Z"))

	var started []demoProcess
	stopped := false
	stop := func() []string {
		if stopped {
			return nil
		}
		stopped = true
		var unclean []string
		for i := len(started) - 1; i >= 0; i-- {
			started[i].child.halt()
			if code := started[i].child.exitCode(); code != 0 {
				unclean = append(unclean, fmt.Sprintf("%s: %s, its log is %s", started[i].name, started[i].child.ending(), started[i].log))
			}
		}
		return unclean
	}
	defer stop()
	start := func(name, logPath string, env []string, program string) (*child, error) {
		c, err := startChild(logPath, stopGrace, env, program)
		if err != nil {
			return nil, err
		}
		started = append(started, demoProcess{name: name, log: logPath, child: c})
		return c, nil
	}

	redis, err := openRedis(ctx, cfg)
	if err != nil {
		return err
	}
	defer redis.close()
	chain, err := startChain(ctx, cfg, p, client, redis, base, logger)
	if err != nil {
		return err
	}
	defer chain.halt()
	started = append(started, demoProcess{lineProcess, chain.lineLog, chain.line}, demoProcess{feedProcess, chain.feedLog, chain.feed})

	serviceURL, err := localURL(cfg.ServiceAddr)
	if err != nil {
		return err
	}
	wallet, err := start(walletProcess, base+"-wallet.log", serviceEnv(cfg), cfg.ServicePath)
	if err != nil {
		return err
	}
	if err := waitReady(ctx, client, wallet, walletProcess, serviceURL+"/healthz", startTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, base+"-wallet.log")
	}
	logger.Printf("wallet-service is up on %s and %s, its log is %s", cfg.ServiceAddr, cfg.ServiceGRPCAddr, base+"-wallet.log")

	player, _, err := startPlayer(ctx, cfg, client, base+"-player.log", logger)
	if err != nil {
		return err
	}
	started = append(started, demoProcess{playerProcess, base + "-player.log", player})

	bffURL, err := localURL(cfg.BFFAddr)
	if err != nil {
		return err
	}
	bffAdminURL, err := localURL(cfg.BFFAdminAddr)
	if err != nil {
		return err
	}
	bff, err := start(bffProcess, base+"-bff.log", bffEnv(cfg, p), cfg.BFFPath)
	if err != nil {
		return err
	}
	if err := waitReady(ctx, client, bff, bffProcess, bffAdminURL+"/healthz", bffStartTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, base+"-bff.log")
	}
	logger.Printf("BFF is up on %s in its dev profile, its log is %s", cfg.BFFAddr, base+"-bff.log")

	settlement, _, err := startSettlement(ctx, cfg, client, base+"-settlement.log", logger)
	if err != nil {
		return err
	}
	started = append(started, demoProcess{settlementProcess, base + "-settlement.log", settlement})

	realtimeAdminURL, err := localURL(cfg.RealtimeAdminAddr)
	if err != nil {
		return err
	}
	realtime, err := start(realtimeProcess, base+"-realtime.log", realtimeEnv(cfg), cfg.RealtimePath)
	if err != nil {
		return err
	}
	if err := waitReady(ctx, client, realtime, realtimeProcess, realtimeAdminURL+"/healthz", realtimeStartTimeout); err != nil {
		return fmt.Errorf("%w; its log is %s", err, base+"-realtime.log")
	}
	logger.Printf("realtime-service is up on %s, its log is %s", cfg.RealtimeAddr, base+"-realtime.log")

	site, err := startSite(ctx, cfg, client, base, bffURL, logger)
	if err != nil {
		return err
	}
	started = append(started, demoProcess{siteProcess, site.log, site.child})

	lines, err := demoWelcome(cfg, p, base)
	if err != nil {
		return err
	}
	for _, line := range lines {
		logger.Print(line)
	}

	ended := make(chan demoProcess, len(started))
	for _, process := range started {
		go func() {
			<-process.child.exited
			ended <- process
		}()
	}
	select {
	case <-ctx.Done():
		logger.Print("stopping the demo")
		if unclean := stop(); len(unclean) > 0 {
			return fmt.Errorf("the demo stopped, but not cleanly: %v", unclean)
		}
		logger.Print("the demo stopped: every process it started has exited cleanly")
		return nil
	case gone := <-ended:
		return errors.New(gone.name + " exited on its own: " + gone.child.ending() + "; its log is " + gone.log)
	}
}

// demoWelcome is what the demo prints once it runs: where the site and the
// back-office are, who signs in, and how fast a match goes.
func demoWelcome(cfg config, p profile, base string) ([]string, error) {
	proxy, err := url.Parse(cfg.ProxyURL)
	if err != nil {
		return nil, fmt.Errorf("the address of web-proxy %q: %w", cfg.ProxyURL, err)
	}
	at := func(host string) string { return "http://" + host + ":" + proxy.Port() }
	lines := []string{"the demo runs; stop it with Ctrl+C"}
	for i, host := range siteBrandHosts {
		lines = append(lines, fmt.Sprintf("the site of %s: %s", demoStaff[i].brand, at(host)))
	}
	lines = append(lines, "the back-office: "+at("bo.localhost"))
	for _, staff := range demoStaff {
		lines = append(lines, fmt.Sprintf("staff of %s: %s", staff.brand, staff.users))
	}
	lines = append(lines,
		"staff of every brand: root, who picks the brand in the menu",
		fmt.Sprintf("the staff's password is %s in .env", staffPasswordVariable),
		"a player signs up on a site with «Зарегистрироваться», tops up with «Пополнить» (test money) and bets from the line",
		fmt.Sprintf("a match comes into the line %s before it starts and is live %s; its bets are settled when it ends",
			eventLifetime(p)-demoLive(p), demoLive(p)),
		"the logs are "+base+"-*.log",
	)
	return lines, nil
}
