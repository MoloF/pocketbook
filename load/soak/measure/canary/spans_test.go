package canary

import (
	"encoding/base64"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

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

// The spans of a run are those the Collector wrote after it started: in the
// file current then, from where it was, and in every file the Collector made
// since. The files of earlier runs are deleted at the start of a run; spans
// of an earlier run in the current file are left unread.
func TestCanary_spansOfTheRun(t *testing.T) {
	dir := t.TempDir()
	writeSpanFile(t, filepath.Join(dir, "spans-2026-12-11T10-00-00.000.json"), `{"old":"`+testToken+`"}`)
	writeSpanFile(t, filepath.Join(dir, spansFile), `{"before":"`+testToken+`"}`)
	c, err := Start(testToken, dir)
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
