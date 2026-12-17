package canary

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	// spansFile is the file the Collector writes now; it renames a full one
	// to a backup with a time in its name (deploy/compose/otel-collector.yaml).
	spansFile = "spans.json"
	// SpansFlush is what the Collector is given after the last service has
	// stopped: its file exporter flushes every second.
	SpansFlush = 3 * time.Second
)

// playerSpan is how a batch of player-service spans names its service in
// OTLP's JSON: the run's spans must hold one, or the canary did not see the
// service that keeps the personal data.
var playerSpan = []byte(`{"key":"service.name","value":{"stringValue":"player"}}`)

// scanSpans searches the frames the Collector wrote during the run: from
// where the run started in the file that was current then, and the files it
// wrote after. A frame is a four-byte big-endian length, then a zstd frame
// holding a span batch's JSON.
func (c *Canary) scanSpans(s *scanner) (source Source, written, ofPlayer int64, err error) {
	source = Source{Name: "spans"}
	files, err := c.spanFiles()
	if err != nil {
		return source, 0, 0, err
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return source, 0, 0, err
	}
	defer decoder.Close()
	for i, name := range files {
		from := int64(0)
		if i == 0 {
			from = c.spansFrom
		}
		read, err := scanSpanFile(s, decoder, filepath.Join(c.spansDir, name), from)
		written += read.size - from
		source.Items += read.frames
		source.Bytes += read.raw
		ofPlayer += read.ofPlayer
		if err != nil {
			return source, written, ofPlayer, fmt.Errorf("%s: %w", name, err)
		}
	}
	return source, written, ofPlayer, nil
}

// spanFiles are the files of spans in the order they were written. The
// backups are named after the time they were made, so their order is that of
// their names; the current file comes last. The first file is the one
// current when the run started, renamed or not.
func (c *Canary) spanFiles() ([]string, error) {
	entries, err := os.ReadDir(c.spansDir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && entry.Name() != spansFile {
			files = append(files, entry.Name())
		}
	}
	slices.Sort(files)
	return append(files, spansFile), nil
}

// spanFileRead is what the canary read of one file of spans: its size, its
// frames, their bytes once decompressed, and the frames with spans of
// player-service.
type spanFileRead struct {
	size, frames, raw, ofPlayer int64
}

// scanSpanFile searches the frames of one file from the offset from.
func scanSpanFile(s *scanner, decoder *zstd.Decoder, path string, from int64) (read spanFileRead, err error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return spanFileRead{size: from}, nil
	}
	if err != nil {
		return read, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return read, err
	}
	read.size = info.Size()
	if _, err := file.Seek(from, io.SeekStart); err != nil {
		return read, err
	}
	reader := bufio.NewReader(file)
	var length [4]byte
	for {
		if _, err := io.ReadFull(reader, length[:]); errors.Is(err, io.EOF) {
			return read, nil
		} else if err != nil {
			return read, fmt.Errorf("the length of a frame: %w", err)
		}
		frame := make([]byte, binary.BigEndian.Uint32(length[:]))
		if _, err := io.ReadFull(reader, frame); err != nil {
			return read, fmt.Errorf("a frame of %d bytes: %w", len(frame), err)
		}
		spans, err := decoder.DecodeAll(frame, nil)
		if err != nil {
			return read, fmt.Errorf("a frame that is not zstd: %w", err)
		}
		read.frames++
		read.raw += int64(len(spans))
		if bytes.Contains(spans, playerSpan) {
			read.ofPlayer++
		}
		s.scan(fmt.Sprintf("spans %s frame %d", filepath.Base(path), read.frames), spans)
	}
}
