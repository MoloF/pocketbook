package main

import (
	"slices"
	"strings"
	"testing"
)

// Round 4 of T-0015 (tester, C2): the canary of a run reads the database of
// Keycloak with the logins of the players the run signed up, so that a
// database that holds none of them fails the run. Without them the check of
// the logins is skipped, and a run would pass reading a database it never
// wrote to.
func TestTheCanaryOfARunGetsItsLogins(t *testing.T) {
	cfg := config{ComposeFile: "deploy/compose/compose.yaml", EnvFile: ".env", KafkaBroker: "localhost:9092", CanaryDSN: "postgres://canary"}
	players := []string{"019b2400-0000-7000-8000-0000000000a1", "019b2400-0000-7000-8000-0000000000a2"}
	sources := canarySourcesOf(cfg, &betRun{players: players}, []string{"wallet.log"})

	if !slices.Equal(sources.logins, players) {
		t.Fatalf("the canary gets the logins %v, want the players of the run %v", sources.logins, players)
	}
	for name, command := range map[string][]string{"database": sources.keycloak, "log": sources.keycloakLog} {
		if !strings.Contains(strings.Join(command, " "), cfg.ComposeFile) || !strings.Contains(strings.Join(command, " "), "keycloak") {
			t.Fatalf("the %s of Keycloak is read by %q, want the container keycloak of %s", name, command, cfg.ComposeFile)
		}
	}
	if !slices.Equal(sources.logs, []string{"wallet.log"}) || sources.broker != cfg.KafkaBroker || sources.dsn != cfg.CanaryDSN {
		t.Fatalf("the canary gets %+v, want the logs, the broker and the account of the run", sources)
	}
	if got := canarySourcesOf(cfg, nil, nil).logins; got != nil {
		t.Fatalf("a run without bets gives the logins %v, want none", got)
	}
}
