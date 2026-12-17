package canary

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// sourcesToken is the marker of TestCanary_everySource: another token than
// that of the other tests of the canary, whose messages stay in the Kafka of
// the package and would be found here too.
const sourcesToken = "piiqrstuvw9876543210"

// A token of a run is the prefix and random letters and digits, and two
// runs never share one.
func TestNewRunToken(t *testing.T) {
	first, err := NewToken()
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewToken()
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{first, second} {
		if len(token) != tokenLength || !strings.HasPrefix(token, tokenPrefix) || strings.Trim(token, tokenLetters) != "" {
			t.Errorf("the token %q is not %d letters and digits after %q", token, tokenLength, tokenPrefix)
		}
	}
	if first == second {
		t.Error("two runs got the same token")
	}
}

// The canary of a run searches every source it is given, and says so: a
// marker in a log line, in a span of the run, in a Kafka message key and in
// a bytea of player.players is found in each of them, with no failure. A run without a broker fails on Kafka; a source skipped without a
// word would leave its hits unseen.
func TestCanary_everySource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	logs := filepath.Join(t.TempDir(), "run-player.log")
	line := `{"msg":"grpc request","note":"` + sourcesToken + `e1@run.test"}` + "\n"
	if err := os.WriteFile(logs, []byte(line), 0o644); err != nil {
		t.Fatal(err)
	}
	spans := t.TempDir()
	c, err := Start(sourcesToken, spans)
	if err != nil {
		t.Fatal(err)
	}
	writeSpanFile(t, filepath.Join(spans, spansFile),
		`{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"player"}}]},"scopeSpans":[{"spans":[{"name":"/x","attributes":[{"key":"player.contact","value":{"stringValue":"`+hex.EncodeToString([]byte(sourcesToken))+`"}}]}]}]}]}`)

	topic := theStand.NewTopic(ctx, t, 1)
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("player-" + sourcesToken), Value: []byte("clean")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	dsn := newDatabase(t)
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if err := theStand.Admin(ctx, strings.TrimPrefix(parsed.Path, "/"), fmt.Sprintf(`
		CREATE SCHEMA IF NOT EXISTS player;
		CREATE TABLE player.players (id int, email bytea);
		INSERT INTO player.players VALUES (1, '\x%s');
		GRANT USAGE ON SCHEMA player TO wallet;
		GRANT SELECT ON ALL TABLES IN SCHEMA player TO wallet`, hex.EncodeToString(append([]byte{1}, sourcesToken...)))); err != nil {
		t.Fatal(err)
	}

	// The database of Keycloak, as the command that reads it in its
	// container writes it: here with a marker, as an email it would keep.
	keycloak := []string{"sh", "-c", `printf 'USER_ENTITY\000%s@run.test' "$0"`, sourcesToken}
	// The log of Keycloak is a source of its own; here it holds no marker.
	keycloakLog := []string{"sh", "-c", "printf 'Keycloak started in 4.2s'"}
	outcome, failures := c.Search(ctx, Sources{Logs: []string{logs}, Broker: theStand.KafkaBrokers(t)[0], DSN: dsn, Keycloak: keycloak, KeycloakLog: keycloakLog})
	if len(failures) != 0 {
		t.Fatalf("a run with every source failed the canary: %q", failures)
	}
	hitIn := map[string]bool{}
	for _, hit := range outcome.Shown {
		switch {
		case hit.Source == "run-player.log":
			hitIn["log"] = true
		case strings.HasPrefix(hit.Source, "spans "):
			hitIn["spans"] = true
		case strings.HasPrefix(hit.Source, "kafka "+topic+"/") && strings.HasSuffix(hit.Source, " key"):
			hitIn["kafka key"] = true
		case hit.Source == "table player.players":
			hitIn["player.players"] = true
		case hit.Source == "keycloak":
			hitIn["keycloak"] = true
		}
	}
	for _, source := range []string{"log", "spans", "kafka key", "player.players", "keycloak"} {
		if !hitIn[source] {
			t.Errorf("no hit in the %s; hits %d: %v", source, outcome.Hits, outcome.Shown)
		}
	}
	if outcome.Hits != 5 {
		t.Errorf("%d hits, want the 5 of the test: %v", outcome.Hits, outcome.Shown)
	}

	_, failures = c.Search(ctx, Sources{Logs: []string{logs}, DSN: dsn})
	if joined := strings.Join(failures, "\n"); !strings.Contains(joined, "Kafka") {
		t.Errorf("a run without a broker: failures %q, want one naming Kafka", joined)
	}
}

// A source with nothing in it proves nothing and fails the run: an empty
// log, and a Collector that wrote no span during the run.
func TestCanary_emptySource(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(t.TempDir(), "run-wallet.log")
	if err := os.WriteFile(logs, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Start(testToken, dir)
	if err != nil {
		t.Fatal(err)
	}
	_, failures := c.Search(context.Background(), Sources{Logs: []string{logs}, Broker: theStand.KafkaBrokers(t)[0]})
	joined := strings.Join(failures, "\n")
	for _, want := range []string{"the log run-wallet.log is empty", "the Collector wrote no span", DSNVariable + " is not set"} {
		if !strings.Contains(joined, want) {
			t.Errorf("failures %q, want one with %q", joined, want)
		}
	}
	if _, failures := c.Search(context.Background(), Sources{}); !strings.Contains(strings.Join(failures, "\n"), "no log of a service") {
		t.Errorf("a run without logs: failures %q", failures)
	}

	// Spans of the run, but none of player-service: the canary did not see
	// the service that keeps the personal data.
	writeSpanFile(t, filepath.Join(dir, spansFile), `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"wallet"}}]}}]}`)
	_, failures = c.Search(context.Background(), Sources{Logs: []string{logs}})
	if joined := strings.Join(failures, "\n"); !strings.Contains(joined, "no span of player-service") {
		t.Errorf("spans without player-service: failures %q", joined)
	}
}

// The database of Keycloak must hold a login of the run, or it is not the
// database the run wrote to, and a dump with bytes in it proves nothing. The
// log of its container is a source of its own, searched like the others.
func TestCanary_keycloakOfTheRun(t *testing.T) {
	c, err := Start(testToken, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const login = "019b2400-0000-7000-8000-0000000000aa"
	withLogin := []string{"sh", "-c", "printf 'USER_ENTITY\\000%s\\000' \"$0\"", login}
	otherLogin := []string{"sh", "-c", "printf 'USER_ENTITY\\000019b2400-0000-7000-8000-0000000000bb\\000'"}
	cleanLog := []string{"sh", "-c", "printf 'Keycloak started'"}
	markedLog := []string{"sh", "-c", "printf 'WARN user %s@run.test' \"$0\"", testToken}
	failuresOf := func(sources Sources, prefix string) []string {
		t.Helper()
		_, failures := c.Search(context.Background(), sources)
		var of []string
		for _, failure := range failures {
			if strings.HasPrefix(failure, prefix) {
				of = append(of, failure)
			}
		}
		return of
	}

	clean := Sources{Keycloak: withLogin, Logins: []string{"another", login}, KeycloakLog: cleanLog}
	if got := append(failuresOf(clean, "canary: the database of Keycloak"), failuresOf(clean, "canary: the log of Keycloak")...); len(got) != 0 {
		t.Fatalf("a database with a login of the run and a clean log failed: %q", got)
	}
	if got := failuresOf(Sources{Keycloak: otherLogin, Logins: []string{login}, KeycloakLog: cleanLog}, "canary: the database of Keycloak"); len(got) != 1 || !strings.Contains(got[0], "none of the 1 logins of the run") {
		t.Fatalf("a database without a login of the run: %q, want it to fail", got)
	}
	for name, log := range map[string][]string{"empty": {"sh", "-c", "true"}, "missing": nil} {
		if got := failuresOf(Sources{Keycloak: withLogin, Logins: []string{login}, KeycloakLog: log}, "canary: the log of Keycloak"); len(got) != 1 {
			t.Fatalf("a log of Keycloak %s: %q, want it to fail", name, got)
		}
	}
	outcome, _ := c.Search(context.Background(), Sources{Keycloak: withLogin, Logins: []string{login}, KeycloakLog: markedLog})
	if outcome.Hits == 0 || !slices.ContainsFunc(outcome.Shown, func(h Hit) bool { return h.Source == "keycloak log" }) {
		t.Fatalf("a log of Keycloak with the marker: %d hits in %v, want one in the log of Keycloak", outcome.Hits, outcome.Shown)
	}
}

// The database of Keycloak is a source like the others. A command that
// succeeds and writes nothing proves nothing and fails the run, as an empty
// log does; a command that fails, or none at all, fails it too. A store with
// bytes in it and no marker gives no failure of Keycloak. TestScanCommand
// checks scanCommand alone, and no other test gives Search an empty store.
func TestCanary_emptyKeycloakStore(t *testing.T) {
	c, err := Start(testToken, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	keycloakFailures := func(command []string) string {
		t.Helper()
		_, failures := c.Search(ctx, Sources{Keycloak: command})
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
