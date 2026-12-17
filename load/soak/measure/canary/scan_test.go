package canary

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"google.golang.org/protobuf/proto"

	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
)

// testToken is the tests' marker, in a run token's form.
const testToken = "piiabcdefgh012345678"

// base64At encodes the token with shift bytes before it and some after, as
// a value of bytes lies in a JSON body or a column: the token starts at
// another place in a group of three each time.
func base64At(encoding *base64.Encoding, shift int) []byte {
	blob := append(bytes.Repeat([]byte{0xfe}, shift), []byte(testToken)...)
	blob = append(blob, 0x01, 0x02)
	return []byte(encoding.EncodeToString(blob))
}

// The canary finds the marker wherever a run may leave it — a log line, a
// Collector span, a Kafka message's value and header, a table row in COPY's
// text, its text and its bytea — as it is, in
// hex and in base64 at every one of its three places in a group of three
// bytes; and finds nothing in clean data. Each row is one way personal data
// leaks: a service that logs an email under a name ReplaceAttr does not
// know, an email in an attribute of a span the Collector does not delete, a
// name in PlayerUpdated, an email in a table of wallet-service.
func TestCanaryForms(t *testing.T) {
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
func TestScanner_stream(t *testing.T) {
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

// The finder of the logins sees a login cut across two reads of the output.
func TestFinder_acrossWrites(t *testing.T) {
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
