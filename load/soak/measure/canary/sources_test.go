package canary

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// Kafka is read from the start of every partition of every topic: the marker
// in the value of a message and in a header of another is found.
func TestScanKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	topic := theStand.NewTopic(ctx, t, 3)
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	updated, err := proto.Marshal(&playerv1.PlayerUpdated{PlayerId: "p", Currency: "Canary " + testToken})
	if err != nil {
		t.Fatal(err)
	}
	records := []*kgo.Record{
		{Topic: topic, Key: []byte("a"), Value: updated},
		{Topic: topic, Key: []byte("b"), Value: []byte("clean"), Headers: []kgo.RecordHeader{{Key: "note", Value: []byte(hex.EncodeToString([]byte(testToken)))}}},
		{Topic: topic, Key: []byte("c"), Value: []byte("clean")},
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	s := newScanner(testToken)
	source, err := scanKafka(ctx, s, theStand.KafkaBrokers(t)[0])
	if err != nil {
		t.Fatal(err)
	}
	if source.Items < 3 {
		t.Errorf("%d messages read, want the 3 of the test at least", source.Items)
	}
	forms := map[string]bool{}
	for _, hit := range s.shown {
		if strings.Contains(hit.Source, topic) {
			forms[hit.Form] = true
		}
	}
	if !forms["raw"] || !forms["hex"] {
		t.Errorf("hits in the topic of the test: %v, want raw in a value and hex in a header", s.shown)
	}
}

// Every table of every schema is copied, its text and its bytea, and the
// table of the players has to be there with rows.
func TestScanTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dsn := newDatabase(t)
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	database := strings.TrimPrefix(parsed.Path, "/")
	setup := func(statement string) {
		t.Helper()
		if err := theStand.Admin(ctx, database, statement); err != nil {
			t.Fatal(err)
		}
	}
	setup(`CREATE SCHEMA IF NOT EXISTS player;
		CREATE TABLE player.players (id int, full_name bytea);
		GRANT USAGE ON SCHEMA player TO wallet;
		GRANT SELECT ON ALL TABLES IN SCHEMA player TO wallet`)

	if _, err := scanTables(ctx, newScanner(testToken), dsn); err == nil || !strings.Contains(err.Error(), "player.players has no row") {
		t.Fatalf("scanTables over an empty table of the players = %v, want the empty source named", err)
	}

	setup(fmt.Sprintf(`INSERT INTO player.players VALUES (1, '\x%s'), (2, '\x00ff')`, hex.EncodeToString(append([]byte{9}, testToken...))))
	setup(fmt.Sprintf(`CREATE TABLE public.leak (note text); INSERT INTO public.leak VALUES ('%s'); GRANT SELECT ON public.leak TO wallet`, testToken+"e1@run.test"))
	s := newScanner(testToken)
	sources, err := scanTables(ctx, s, dsn)
	if err != nil {
		t.Fatal(err)
	}
	forms := map[string]string{}
	for _, hit := range s.shown {
		forms[hit.Source] = hit.Form
	}
	if forms["table player.players"] != "hex" || forms["table public.leak"] != "raw" {
		t.Errorf("hits %v, want hex in the bytea of player.players and raw in the text of public.leak", s.shown)
	}
	found := map[string]int64{}
	for _, source := range sources {
		found[source.Name] = source.Items
	}
	if found["table player.players"] != 2 || found["table bet.bets"] != 0 {
		t.Errorf("sources %v, want the 2 rows of player.players and the empty tables of wallet-service too", sources)
	}
}

// The canary reads the database of Keycloak, the second place that knows the
// players: a marker there, as an email Keycloak would keep, is a hit; a
// command that writes nothing or fails is no search at all.
func TestScanCommand(t *testing.T) {
	token, err := NewToken()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s := newScanner(token)
	source, err := scanCommand(ctx, s, "keycloak", []string{"sh", "-c", `printf 'USER_ENTITY\000%se1@run.test\000' "$0"`, token}, nil)
	if err != nil || source.Bytes == 0 || s.hits == 0 {
		t.Fatalf("a marker in the database of Keycloak: %d bytes, %d hits, %v; want a hit", source.Bytes, s.hits, err)
	}
	clean := newScanner(token)
	if source, err := scanCommand(ctx, clean, "keycloak", []string{"sh", "-c", "printf 'USER_ENTITY 019b2400-0000-7000-8000-00000000000a'"}, nil); err != nil || source.Bytes == 0 || clean.hits != 0 {
		t.Fatalf("a database of logins only: %d bytes, %d hits, %v; want no hit", source.Bytes, clean.hits, err)
	}
	if _, err := scanCommand(ctx, clean, "keycloak", []string{"sh", "-c", "exit 3"}, nil); err == nil {
		t.Fatal("a command that failed was taken for a search")
	}
	if _, err := scanCommand(ctx, clean, "keycloak", nil, nil); err == nil {
		t.Fatal("no command was taken for a search")
	}
}
