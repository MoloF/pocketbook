package main

import (
	"context"
	"strings"
	"testing"
)

// T-0015 AC-04, round 2 (tester), PR-100303: the database of Keycloak is a
// source like the others. A command that succeeds and writes nothing proves
// nothing and fails the run, as an empty log does; a command that fails, or
// none at all, fails it too. A store with bytes in it and no marker gives no
// failure of Keycloak. TestCanaryReadsTheDatabaseOfKeycloak checks
// scanCommand alone, and no other test gives search an empty store.
func TestCanaryFailsOnAnEmptyKeycloakStore(t *testing.T) {
	c, err := startCanary(testToken, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	keycloakFailures := func(command []string) string {
		t.Helper()
		_, failures := c.search(ctx, canarySources{keycloak: command})
		var ofKeycloak []string
		for _, failure := range failures {
			// The temporary directory of the spans is named after the test,
			// so a failure of another source may hold the word Keycloak.
			if strings.HasPrefix(failure, "canary: the database of Keycloak") {
				ofKeycloak = append(ofKeycloak, failure)
			}
		}
		return strings.Join(ofKeycloak, "\n")
	}
	for _, tt := range []struct {
		name    string
		command []string
		want    string
	}{
		{"a store that writes nothing", []string{"sh", "-c", "true"}, "the database of Keycloak is empty"},
		{"a command that fails", []string{"sh", "-c", "exit 3"}, "the database of Keycloak: sh: exit status 3"},
		{"no command", nil, "the database of Keycloak: no command reads it"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := keycloakFailures(tt.command); !strings.Contains(got, tt.want) {
				t.Fatalf("failures of Keycloak %q, want one with %q", got, tt.want)
			}
		})
	}
	if got := keycloakFailures([]string{"sh", "-c", "printf 'USER_ENTITY 019b2400-0000-7000-8000-00000000000a'"}); got != "" {
		t.Fatalf("a store of logins only failed the canary: %q", got)
	}
}
