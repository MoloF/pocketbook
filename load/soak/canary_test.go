package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/chain"
	"github.com/MoloF/pocketbook/load/soak/load"
)

// The canary reads Keycloak's database with the logins of the players the
// run signed up, so that a database holding none of them fails the run.
// Without them the login check is skipped, and a run would pass reading a
// database it never wrote to.
func TestCanarySourcesOf_logins(t *testing.T) {
	cfg := chain.Config{ComposeFile: "deploy/compose/compose.yaml", EnvFile: ".env", KafkaBroker: "localhost:9092", CanaryDSN: "postgres://canary"}
	players := []string{"019b2400-0000-7000-8000-0000000000a1", "019b2400-0000-7000-8000-0000000000a2"}
	sources := canarySourcesOf(cfg, &load.Bets{Players: players}, []string{"wallet.log"})

	if !slices.Equal(sources.Logins, players) {
		t.Fatalf("the canary gets the logins %v, want the players of the run %v", sources.Logins, players)
	}
	for name, command := range map[string][]string{"database": sources.Keycloak, "log": sources.KeycloakLog} {
		if !strings.Contains(strings.Join(command, " "), cfg.ComposeFile) || !strings.Contains(strings.Join(command, " "), "keycloak") {
			t.Fatalf("the %s of Keycloak is read by %q, want the container keycloak of %s", name, command, cfg.ComposeFile)
		}
	}
	if !slices.Equal(sources.Logs, []string{"wallet.log"}) || sources.Broker != cfg.KafkaBroker || sources.DSN != cfg.CanaryDSN {
		t.Fatalf("the canary gets %+v, want the logs, the broker and the account of the run", sources)
	}
	if got := canarySourcesOf(cfg, nil, nil).Logins; got != nil {
		t.Fatalf("a run without bets gives the logins %v, want none", got)
	}
}
