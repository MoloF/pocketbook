package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// testToken is the marker of the tests: the form of a token of a run.
const testToken = "piiabcdefgh012345678"

// A token of a run is the prefix and random letters and digits, and two
// runs never share one.
func TestRunTokenIsFreshAndOfItsForm(t *testing.T) {
	first, err := newRunToken()
	if err != nil {
		t.Fatal(err)
	}
	second, err := newRunToken()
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

// base64At encodes the token with shift bytes before it and some after, as
// a value of bytes lies in a JSON body or a column: the token starts at
// another place in a group of three each time.
func base64At(encoding *base64.Encoding, shift int) []byte {
	blob := append(bytes.Repeat([]byte{0xfe}, shift), []byte(testToken)...)
	blob = append(blob, 0x01, 0x02)
	return []byte(encoding.EncodeToString(blob))
}

// T-0015 AC-04: the canary finds the marker wherever a run may leave it — a
// line of a log, a span of the Collector, the value and a header of a
// message of Kafka, a row of a table in the text of COPY, its text and its
// bytea — as it is, in hex and in base64 at every one of its three places
// in a group of three bytes; and finds nothing in clean data. Each row is
// one way personal data leaks: a service that logs an email under a name
// ReplaceAttr does not know, an email in an attribute of a span the
// Collector does not delete, a name in PlayerUpdated, an email in a table
// of wallet-service.
func TestCanaryFindsTheMarkerInEveryForm(t *testing.T) {
	email := testToken + "e7@run.test"
	updated, err := proto.Marshal(&playerv1.PlayerUpdated{PlayerId: "p", Currency: "Canary " + testToken + "n7"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		data     []byte
		wantForm string
	}{
		{"a log line of slog.String(\"note\", email)", []byte(`{"time":"x","level":"INFO","msg":"registered","note":"` + email + `"}` + "\n"), "raw"},
		{"an email in a span under an attribute the Collector keeps", []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"/x","attributes":[{"key":"player.contact","value":{"stringValue":"` + email + `"}}]}]}]}]}`), "raw"},
		{"a name in PlayerUpdated, a message of Kafka", updated, "raw"},
		{"a header of a message of Kafka, in hex", []byte(hex.EncodeToString([]byte("x" + testToken + "y"))), "hex"},
		{"a value in upper-case hex", []byte(strings.ToUpper(hex.EncodeToString([]byte("zz" + testToken)))), "hex"},
		{"an email in a row of a table of wallet-service", []byte("8f1c\t" + email + "\t2026-12-12\n"), "raw"},
		{"a bytea of a row in the text of COPY", []byte("8f1c\t\\\\x" + hex.EncodeToString(append([]byte{0, 1}, testToken...)) + "\n"), "hex"},
		{"a bytes attribute of a span, base64 at shift 0", base64At(base64.StdEncoding, 0), "base64 shift 0"},
		{"base64 at shift 1", base64At(base64.StdEncoding, 1), "base64 shift 1"},
		{"base64 at shift 2", base64At(base64.StdEncoding, 2), "base64 shift 2"},
		{"base64 of URLs at shift 0", base64At(base64.RawURLEncoding, 0), "shift 0"},
		{"base64 of URLs at shift 1", base64At(base64.RawURLEncoding, 1), "shift 1"},
		{"base64 of URLs at shift 2", base64At(base64.RawURLEncoding, 2), "shift 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScanner(testToken)
			s.scan("item", tt.data)
			if s.hits == 0 {
				t.Fatalf("no hit in %q", tt.data)
			}
			if !strings.Contains(strings.ToLower(s.shown[0].Form), tt.wantForm) {
				t.Errorf("the hit is in the form %q, want %q", s.shown[0].Form, tt.wantForm)
			}
			// The same through the reader of the streams.
			streamed := newScanner(testToken)
			if _, err := streamed.stream("stream", bytes.NewReader(tt.data)); err != nil || streamed.hits != s.hits {
				t.Errorf("the stream found %d hits (%v), the item %d", streamed.hits, err, s.hits)
			}
		})
	}

	clean := newScanner(testToken)
	other := "piizzzzzzzzzzzzzzzzz"
	for _, data := range [][]byte{
		[]byte(`{"msg":"registered","player_id":"019b2400-0000-7000-8000-000000000001","email":"***"}`),
		[]byte(other + hex.EncodeToString([]byte(other)) + base64.StdEncoding.EncodeToString([]byte(other))),
		[]byte(testToken[:tokenLength-1]),
	} {
		clean.scan("clean", data)
	}
	if clean.hits != 0 {
		t.Errorf("clean data gave %d hits: %v", clean.hits, clean.shown)
	}
}

// A stream is read in chunks, and the end of each is searched again with
// the next: a marker across two chunks is found, and found once, however
// the stream is cut.
func TestStreamFindsTheMarkerAcrossChunks(t *testing.T) {
	// The first marker starts 7 bytes before the end of the first chunk.
	acrossChunks := append(bytes.Repeat([]byte("x"), chunkBytes-7), []byte(testToken)...)
	acrossChunks = append(acrossChunks, bytes.Repeat([]byte("y"), 100)...)
	acrossChunks = append(acrossChunks, []byte(" "+testToken)...)
	short := []byte("x" + testToken + strings.Repeat("y", 50) + testToken + "z")
	for _, tt := range []struct {
		name string
		data []byte
		cut  func(*bytes.Reader) io.Reader
	}{
		{"in chunks", acrossChunks, func(r *bytes.Reader) io.Reader { return r }},
		{"half a chunk at a time", acrossChunks, func(r *bytes.Reader) io.Reader { return iotest.HalfReader(r) }},
		{"a byte at a time", short, func(r *bytes.Reader) io.Reader { return iotest.OneByteReader(r) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := tt.data
			s := newScanner(testToken)
			read, err := s.stream("stream", tt.cut(bytes.NewReader(data)))
			if err != nil {
				t.Fatal(err)
			}
			if read != int64(len(data)) {
				t.Errorf("read %d bytes, want %d", read, len(data))
			}
			if s.hits != 2 {
				t.Errorf("%d hits, want 2: each marker once, wherever the stream is cut", s.hits)
			}
		})
	}
}

// writeSpanFile writes frames the way the file exporter of the Collector
// does with compression: four bytes of length and a frame of zstd.
func writeSpanFile(t *testing.T, path string, batches ...string) {
	t.Helper()
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = encoder.Close() }()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	for _, batch := range batches {
		frame := encoder.EncodeAll([]byte(batch), nil)
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(len(frame)))
		if _, err := file.Write(append(length[:], frame...)); err != nil {
			t.Fatal(err)
		}
	}
}

// T-0015 AC-04: the spans of a run are those the Collector wrote after it
// started: in the file current then, from where it was, and in every file
// the Collector made since. The files of earlier runs are deleted at the
// start of a run; spans of an earlier run in the current file are left
// unread.
func TestCanaryReadsTheSpansOfTheRun(t *testing.T) {
	dir := t.TempDir()
	writeSpanFile(t, filepath.Join(dir, "spans-2026-12-11T10-00-00.000.json"), `{"old":"`+testToken+`"}`)
	writeSpanFile(t, filepath.Join(dir, spansFile), `{"before":"`+testToken+`"}`)
	c, err := startCanary(testToken, dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "spans-2026-12-11T10-00-00.000.json")); !os.IsNotExist(err) {
		t.Errorf("the file of an earlier run is still there: %v", err)
	}
	clean := `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"player"}}]},"scopeSpans":[{"spans":[{"name":"/pocketbook.player.v1.PlayerService/GetProfile","attributes":[{"key":"rpc.status_code","value":{"stringValue":"OK"}}]}]}]}]}`
	// The current file is renamed to a backup during the run, and a new one
	// is begun.
	writeSpanFile(t, filepath.Join(dir, spansFile), clean)
	if err := os.Rename(filepath.Join(dir, spansFile), filepath.Join(dir, "spans-2026-12-12T07-00-00.000.json")); err != nil {
		t.Fatal(err)
	}
	writeSpanFile(t, filepath.Join(dir, spansFile), clean, `{"leak":"`+base64.StdEncoding.EncodeToString([]byte("a"+testToken))+`"}`)

	s := newScanner(testToken)
	source, written, ofPlayer, err := c.scanSpans(s)
	if err != nil {
		t.Fatal(err)
	}
	if source.Items != 3 || ofPlayer != 2 {
		t.Errorf("%d frames read, %d of them of player-service; want the 3 of the run, 2 of player-service", source.Items, ofPlayer)
	}
	if written <= 0 {
		t.Errorf("%d bytes written during the run, want more than 0", written)
	}
	if s.hits != 1 || !strings.Contains(s.shown[0].Form, "base64") {
		t.Errorf("hits %d %v, want the one in base64 of the run, not those of before", s.hits, s.shown)
	}
}

// T-0015 AC-04: a source with nothing in it proves nothing and fails the
// run: an empty log, and a Collector that wrote no span during the run.
func TestCanaryFailsOnAnEmptySource(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(t.TempDir(), "run-wallet.log")
	if err := os.WriteFile(logs, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := startCanary(testToken, dir)
	if err != nil {
		t.Fatal(err)
	}
	_, failures := c.search(context.Background(), canarySources{logs: []string{logs}, broker: theStand.KafkaBrokers(t)[0]})
	joined := strings.Join(failures, "\n")
	for _, want := range []string{"the log run-wallet.log is empty", "the Collector wrote no span", canaryDSNVariable + " is not set"} {
		if !strings.Contains(joined, want) {
			t.Errorf("failures %q, want one with %q", joined, want)
		}
	}
	if _, failures := c.search(context.Background(), canarySources{}); !strings.Contains(strings.Join(failures, "\n"), "no log of a service") {
		t.Errorf("a run without logs: failures %q", failures)
	}

	// Spans of the run, but none of player-service: the canary did not see
	// the service that keeps the personal data.
	writeSpanFile(t, filepath.Join(dir, spansFile), `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"wallet"}}]}}]}`)
	_, failures = c.search(context.Background(), canarySources{logs: []string{logs}})
	if joined := strings.Join(failures, "\n"); !strings.Contains(joined, "no span of player-service") {
		t.Errorf("spans without player-service: failures %q", joined)
	}
}

// T-0015 AC-04: Kafka is read from the start of every partition of every
// topic: the marker in the value of a message and in a header of another is
// found.
func TestCanaryReadsEveryTopicFromItsStart(t *testing.T) {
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

// T-0015 AC-04: every table of every schema is copied, its text and its
// bytea, and the table of the players has to be there with rows.
func TestCanaryCopiesEveryTable(t *testing.T) {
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

// PR-100303: the canary reads the database of Keycloak, the second place
// that knows the players: a marker there, as an email Keycloak would keep,
// is a hit; a command that writes nothing or fails is no search at all.
func TestCanaryReadsTheDatabaseOfKeycloak(t *testing.T) {
	token, err := newRunToken()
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

// PR-100308, the tester of round 2: the database of Keycloak must hold a
// login of the run, or it is not the database the run wrote to, and a dump
// with bytes in it proves nothing. Review #13: the log of the container of
// Keycloak is a source of its own, searched like the others.
func TestCanaryReadsKeycloakForTheRun(t *testing.T) {
	c, err := startCanary(testToken, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const login = "019b2400-0000-7000-8000-0000000000aa"
	withLogin := []string{"sh", "-c", "printf 'USER_ENTITY\\000%s\\000' \"$0\"", login}
	otherLogin := []string{"sh", "-c", "printf 'USER_ENTITY\\000019b2400-0000-7000-8000-0000000000bb\\000'"}
	cleanLog := []string{"sh", "-c", "printf 'Keycloak started'"}
	markedLog := []string{"sh", "-c", "printf 'WARN user %s@run.test' \"$0\"", testToken}
	failuresOf := func(sources canarySources, prefix string) []string {
		t.Helper()
		_, failures := c.search(context.Background(), sources)
		var of []string
		for _, failure := range failures {
			if strings.HasPrefix(failure, prefix) {
				of = append(of, failure)
			}
		}
		return of
	}

	clean := canarySources{keycloak: withLogin, logins: []string{"another", login}, keycloakLog: cleanLog}
	if got := append(failuresOf(clean, "canary: the database of Keycloak"), failuresOf(clean, "canary: the log of Keycloak")...); len(got) != 0 {
		t.Fatalf("a database with a login of the run and a clean log failed: %q", got)
	}
	if got := failuresOf(canarySources{keycloak: otherLogin, logins: []string{login}, keycloakLog: cleanLog}, "canary: the database of Keycloak"); len(got) != 1 || !strings.Contains(got[0], "none of the 1 logins of the run") {
		t.Fatalf("a database without a login of the run: %q, want it to fail", got)
	}
	for name, log := range map[string][]string{"empty": {"sh", "-c", "true"}, "missing": nil} {
		if got := failuresOf(canarySources{keycloak: withLogin, logins: []string{login}, keycloakLog: log}, "canary: the log of Keycloak"); len(got) != 1 {
			t.Fatalf("a log of Keycloak %s: %q, want it to fail", name, got)
		}
	}
	outcome, _ := c.search(context.Background(), canarySources{keycloak: withLogin, logins: []string{login}, keycloakLog: markedLog})
	if outcome.Hits == 0 || !slices.ContainsFunc(outcome.Shown, func(h canaryHit) bool { return h.Source == "keycloak log" }) {
		t.Fatalf("a log of Keycloak with the marker: %d hits in %v, want one in the log of Keycloak", outcome.Hits, outcome.Shown)
	}
}

// The finder of the logins sees a login cut across two reads of the output.
func TestFinderSeesAStringAcrossWrites(t *testing.T) {
	f := newFinder([]string{"019b2400-0000-7000-8000-0000000000aa"})
	for _, part := range []string{"USER_ENTITY 019b2400-0000-70", "00-8000-0000000000aa end"} {
		if _, err := f.Write([]byte(part)); err != nil {
			t.Fatal(err)
		}
	}
	if !f.found {
		t.Fatal("a login cut across two writes was not found")
	}
	if g := newFinder([]string{"abc"}); func() bool { _, _ = g.Write([]byte("ab")); _, _ = g.Write([]byte("xc")); return g.found }() {
		t.Fatal("found a string that is not there")
	}
}
