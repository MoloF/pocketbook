package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The canary of a run (MEC-PII, DEC-100143). The personal values of every
// player of the run hold one marker, a random token. Once the services have
// stopped, the canary searches everything the run left for it: the logs of
// the services, every span the Collector wrote to its files, every message
// of every topic of Kafka, and every row of every table of every schema,
// the schema of player-service among them, where the values lie encrypted.
// It looks for the token as it is, in hex and in base64, the way a value
// may sit in a protobuf, a JSON body or a bytea column. A hit fails the
// budget pii_canary_hits; a source with nothing in it fails the run, since
// a search there proves nothing.
//
// The canary never prints, logs or writes the token: the report names a
// source and a form, not the value.

const (
	// tokenLetters is the alphabet of the token; tokenLength its length,
	// prefix included. Twenty characters leave a stable core of 24
	// characters of base64 at every shift.
	tokenLetters = "abcdefghijklmnopqrstuvwxyz0123456789"
	tokenPrefix  = "pii"
	tokenLength  = 20
	// spansFile is the file the Collector writes now; it renames a full one
	// to a backup with a time in its name (deploy/compose/otel-collector.yaml).
	spansFile = "spans.json"
	// spansFlush is what the Collector is given after the last service has
	// stopped: its file exporter flushes every second.
	spansFlush = 3 * time.Second
	// canaryTimeout bounds the whole search.
	canaryTimeout = 5 * time.Minute
	// hitsShown is how many hits the report names; the budget is their
	// number, which the report gives in full.
	hitsShown = 20
	// chunkBytes is what the streams are read in.
	chunkBytes = 1 << 20
)

// playerSpan is how a batch of spans of player-service names its service in
// the JSON of OTLP: the spans of the run must hold one, or the canary did
// not see the service that keeps the personal data.
var playerSpan = []byte(`{"key":"service.name","value":{"stringValue":"player"}}`)

// newRunToken returns a fresh marker of a run.
func newRunToken() (string, error) {
	random := make([]byte, tokenLength-len(tokenPrefix))
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	token := []byte(tokenPrefix)
	for _, b := range random {
		token = append(token, tokenLetters[int(b)%len(tokenLetters)])
	}
	return string(token), nil
}

// canaryForm is one way the token may be written: its name and its bytes.
type canaryForm struct {
	name    string
	pattern []byte
}

// canaryForms are the forms of the token searched for: as it is, in hex of
// either case, and in base64 of both alphabets at the three places it may
// start within a group of three bytes. Of a base64 form only the stable
// core is taken: the characters that come from the token alone, whatever
// stands before and after it.
func canaryForms(token string) []canaryForm {
	lower := hex.EncodeToString([]byte(token))
	forms := []canaryForm{{"raw", []byte(token)}, {"hex", []byte(lower)}}
	// A token of letters up to i and digits has no letter in its hex.
	if upper := strings.ToUpper(lower); upper != lower {
		forms = append(forms, canaryForm{"HEX", []byte(upper)})
	}
	for shift := range 3 {
		// The token starts shift bytes into a group of three: the first
		// (3-shift)%3 bytes of it share their group with bytes before it.
		skip := (3 - shift) % 3
		whole := (len(token) - skip) / 3 * 3
		core := []byte(token[skip : skip+whole])
		for _, alphabet := range []struct {
			name     string
			encoding *base64.Encoding
		}{{"base64", base64.RawStdEncoding}, {"base64url", base64.RawURLEncoding}} {
			pattern := []byte(alphabet.encoding.EncodeToString(core))
			if slices.ContainsFunc(forms, func(f canaryForm) bool { return bytes.Equal(f.pattern, pattern) }) {
				continue
			}
			forms = append(forms, canaryForm{fmt.Sprintf("%s shift %d", alphabet.name, shift), pattern})
		}
	}
	return forms
}

// canaryHit is one form of the token found in one place.
type canaryHit struct {
	Source string `json:"source"`
	Form   string `json:"form"`
}

// canarySource is one source the canary searched: what it is, how many
// bytes and items it held. Items are lines, frames of spans, messages of
// Kafka or rows.
type canarySource struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
	Items int64  `json:"items"`
}

// scanner searches bytes for the forms of the token.
type scanner struct {
	forms   []canaryForm
	overlap int
	hits    int
	shown   []canaryHit
}

func newScanner(token string) *scanner {
	s := &scanner{forms: canaryForms(token)}
	for _, form := range s.forms {
		s.overlap = max(s.overlap, len(form.pattern)-1)
	}
	return s
}

func (s *scanner) hit(source, form string) {
	s.hits++
	if len(s.shown) < hitsShown {
		s.shown = append(s.shown, canaryHit{Source: source, Form: form})
	}
}

// scan searches one item, a message or a field of one, and counts every
// place a form is found.
func (s *scanner) scan(source string, data []byte) {
	for _, form := range s.forms {
		for i := 0; i <= len(data)-len(form.pattern); {
			at := bytes.Index(data[i:], form.pattern)
			if at < 0 {
				break
			}
			s.hit(source, form.name)
			i += at + 1
		}
	}
}

// stream searches a stream as it is read, chunk by chunk: the end of a
// chunk is kept and searched again with the next, so that a form across two
// chunks is found, and found once.
func (s *scanner) stream(source string, r io.Reader) (read int64, err error) {
	var kept []byte
	chunk := make([]byte, chunkBytes)
	for {
		n, readErr := r.Read(chunk)
		if n > 0 {
			read += int64(n)
			window := append(kept, chunk[:n]...)
			for _, form := range s.forms {
				for i := 0; i <= len(window)-len(form.pattern); {
					at := bytes.Index(window[i:], form.pattern)
					if at < 0 {
						break
					}
					// A place that ends within the kept bytes was found with
					// the chunk before.
					if i+at+len(form.pattern) > len(kept) {
						s.hit(source, form.name)
					}
					i += at + 1
				}
			}
			kept = slices.Clone(window[max(len(window)-s.overlap, 0):])
		}
		if errors.Is(readErr, io.EOF) {
			return read, nil
		}
		if readErr != nil {
			return read, readErr
		}
	}
}

// canaryOutcome is what the canary found.
type canaryOutcome struct {
	Hits  int         `json:"hits"`
	Shown []canaryHit `json:"hits_shown,omitempty"`
	// Forms is how many forms of the token were searched for.
	Forms   int            `json:"forms"`
	Sources []canarySource `json:"sources"`
	// SpanBytesWritten is what the Collector wrote to its files during the
	// run: the disk a run costs.
	SpanBytesWritten int64 `json:"span_bytes_written"`
	// PlayerSpanFrames counts the frames of spans that hold spans of
	// player-service.
	PlayerSpanFrames int64 `json:"player_span_frames"`
}

// canaryRun is the canary of one run: the token, and the size of the span
// files before the run, so that only what the run wrote is read.
type canaryRun struct {
	token    string
	spansDir string
	// spansFrom is where the frames of this run start in the span file that
	// was current when the run started.
	spansFrom int64
}

// startCanary deletes the span files earlier runs left, but the current
// one, which the Collector holds open, and notes where this run starts in
// it.
func startCanary(token, spansDir string) (*canaryRun, error) {
	entries, err := os.ReadDir(spansDir)
	if err != nil {
		return nil, fmt.Errorf("the directory of the spans %s: %w; `make up` makes it", spansDir, err)
	}
	c := &canaryRun{token: token, spansDir: spansDir}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if entry.Name() != spansFile {
			if err := os.Remove(filepath.Join(spansDir, entry.Name())); err != nil {
				return nil, fmt.Errorf("remove the spans of an earlier run: %w", err)
			}
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		c.spansFrom = info.Size()
	}
	return c, nil
}

// canarySources is where the canary looks.
type canarySources struct {
	// logs are the logs of the services of the run.
	logs []string
	// broker is the Kafka of the stand.
	broker string
	// dsn is the account of the stand, to PostgreSQL directly.
	dsn string
	// keycloak is the command that writes the files of the database of
	// Keycloak to its output: the second place of personal data, which
	// keeps a login of a player and nothing personal (PR-100303).
	keycloak []string
	// logins are the logins, the player_ids, the run made in Keycloak: the
	// database read must hold one of them at least, or it is not the one
	// the run wrote to. None given, none is looked for.
	logins []string
	// keycloakLog is the command that writes the log of Keycloak, of its
	// container, to its output.
	keycloakLog []string
}

// canarySourcesOf is what the canary of a run searches: the logs of its
// services, Kafka, PostgreSQL, and the database and the log of Keycloak,
// with the logins of the players the run signed up, of which the database
// read must hold one. A run without bets has no logins, and its database of
// Keycloak is read without that check.
func canarySourcesOf(cfg config, bets *betRun, logs []string) canarySources {
	var logins []string
	if bets != nil {
		logins = bets.players
	}
	return canarySources{
		logs: logs, broker: cfg.KafkaBroker, dsn: cfg.CanaryDSN,
		keycloak: keycloakDatabase(cfg.ComposeFile, cfg.EnvFile), logins: logins,
		keycloakLog: keycloakLog(cfg.ComposeFile, cfg.EnvFile),
	}
}

// search runs the canary over every source. failures are the sources that
// could not be read or held nothing; the outcome holds what was found.
func (c *canaryRun) search(ctx context.Context, sources canarySources) (canaryOutcome, []string) {
	ctx, cancel := context.WithTimeout(ctx, canaryTimeout)
	defer cancel()
	s := newScanner(c.token)
	outcome := canaryOutcome{Forms: len(s.forms)}
	var failures []string
	fail := func(format string, args ...any) {
		failures = append(failures, "canary: "+fmt.Sprintf(format, args...))
	}

	if len(sources.logs) == 0 {
		fail("no log of a service to search")
	}
	for _, path := range sources.logs {
		source, err := scanLog(s, path)
		outcome.Sources = append(outcome.Sources, source)
		switch {
		case err != nil:
			fail("the log %s: %v", source.Name, err)
		case source.Bytes == 0:
			fail("the log %s is empty", source.Name)
		}
	}

	spans, written, ofPlayer, err := c.scanSpans(s)
	outcome.Sources = append(outcome.Sources, spans)
	outcome.SpanBytesWritten, outcome.PlayerSpanFrames = written, ofPlayer
	switch {
	case err != nil:
		fail("the spans: %v", err)
	case written <= 0 || spans.Items == 0:
		fail("the Collector wrote no span to %s during the run", c.spansDir)
	case ofPlayer == 0:
		fail("no span of player-service among the %d frames the Collector wrote during the run", spans.Items)
	}

	var kafka canarySource
	err = errors.New("no broker to read")
	if sources.broker != "" {
		kafka, err = scanKafka(ctx, s, sources.broker)
	}
	outcome.Sources = append(outcome.Sources, kafka)
	switch {
	case err != nil:
		fail("Kafka: %v", err)
	case kafka.Items == 0:
		fail("Kafka has no message")
	}

	tables, err := scanTables(ctx, s, sources.dsn)
	outcome.Sources = append(outcome.Sources, tables...)
	if err != nil {
		fail("PostgreSQL: %v", err)
	}

	logins := newFinder(sources.logins)
	keycloak, err := scanCommand(ctx, s, "keycloak", sources.keycloak, logins)
	outcome.Sources = append(outcome.Sources, keycloak)
	switch {
	case err != nil:
		fail("the database of Keycloak: %v", err)
	case keycloak.Bytes == 0:
		fail("the database of Keycloak is empty")
	case len(sources.logins) > 0 && !logins.found:
		fail("the database of Keycloak holds none of the %d logins of the run: it is not the database the run wrote to", len(sources.logins))
	}

	keycloakLog, err := scanCommand(ctx, s, "keycloak log", sources.keycloakLog, nil)
	outcome.Sources = append(outcome.Sources, keycloakLog)
	switch {
	case err != nil:
		fail("the log of Keycloak: %v", err)
	case keycloakLog.Bytes == 0:
		fail("the log of Keycloak is empty")
	}

	outcome.Hits, outcome.Shown = s.hits, s.shown
	return outcome, failures
}

// scanCommand searches what a command writes to its output: the files of
// the database of Keycloak, read in its container, or its log. Its errors
// are not kept: they could quote what it read. A finder given sees the
// output too.
func scanCommand(ctx context.Context, s *scanner, name string, command []string, also *finder) (canarySource, error) {
	source := canarySource{Name: name}
	if len(command) == 0 {
		return source, errors.New("no command reads it")
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return source, err
	}
	if err := cmd.Start(); err != nil {
		return source, fmt.Errorf("start %s: %w", command[0], err)
	}
	var output io.Reader = stdout
	if also != nil {
		output = io.TeeReader(stdout, also)
	}
	source.Bytes, err = s.stream(name, output)
	waitErr := cmd.Wait()
	if err != nil {
		return source, err
	}
	if waitErr != nil {
		return source, fmt.Errorf("%s: %w", command[0], waitErr)
	}
	source.Items = 1
	return source, nil
}

// keycloakLog is the command that writes the log of the container of
// Keycloak of the stand to its output (review #13).
func keycloakLog(composeFile, envFile string) []string {
	return []string{"docker", "compose", "--env-file", envFile, "--file", composeFile, "logs", "--no-color", "keycloak"}
}

// finder tells whether a stream written to it holds one of its strings, also
// across the writes.
type finder struct {
	wanted [][]byte
	tail   []byte
	keep   int
	found  bool
}

func newFinder(wanted []string) *finder {
	f := &finder{}
	for _, w := range wanted {
		f.wanted = append(f.wanted, []byte(w))
		f.keep = max(f.keep, len(w)-1)
	}
	return f
}

func (f *finder) Write(p []byte) (int, error) {
	if f.found || len(f.wanted) == 0 {
		return len(p), nil
	}
	window := append(f.tail, p...)
	for _, w := range f.wanted {
		if bytes.Contains(window, w) {
			f.found = true
			return len(p), nil
		}
	}
	f.tail = append([]byte(nil), window[max(0, len(window)-f.keep):]...)
	return len(p), nil
}

// keycloakDatabase is the command that writes the files of the database of
// Keycloak of the stand, H2 in its development mode, to its output.
func keycloakDatabase(composeFile, envFile string) []string {
	return []string{"docker", "compose", "--env-file", envFile, "--file", composeFile,
		"exec", "-T", "keycloak", "sh", "-c", "cat /opt/keycloak/data/h2/*.db"}
}

// scanLog searches a log file.
func scanLog(s *scanner, path string) (canarySource, error) {
	source := canarySource{Name: filepath.Base(path)}
	file, err := os.Open(path)
	if err != nil {
		return source, err
	}
	defer func() { _ = file.Close() }()
	counter := &lineCounter{r: file}
	source.Bytes, err = s.stream(source.Name, counter)
	source.Items = counter.lines
	return source, err
}

// lineCounter counts the lines of what is read through it.
type lineCounter struct {
	r     io.Reader
	lines int64
}

func (c *lineCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.lines += int64(bytes.Count(p[:n], []byte{'\n'}))
	return n, err
}

// scanSpans searches the frames the Collector wrote during the run: from
// where the run started in the file that was current then, and the files it
// wrote after. A frame is four bytes of length, big-endian, and a frame of
// zstd with the JSON of a batch of spans.
func (c *canaryRun) scanSpans(s *scanner) (source canarySource, written, ofPlayer int64, err error) {
	source = canarySource{Name: "spans"}
	entries, err := os.ReadDir(c.spansDir)
	if err != nil {
		return source, 0, 0, err
	}
	// The backups are named after the time they were made, so their order
	// is that of their names; the current file comes last. The first file
	// is the one current when the run started, renamed or not.
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && entry.Name() != spansFile {
			files = append(files, entry.Name())
		}
	}
	slices.Sort(files)
	files = append(files, spansFile)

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

// scanKafka reads every topic of the stand but those of the broker itself,
// from the start of every partition to its end as it is now, and searches
// the key, the value and the headers of every message.
func scanKafka(ctx context.Context, s *scanner, broker string) (canarySource, error) {
	source := canarySource{Name: "kafka"}
	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return source, err
	}
	defer admin.Close()
	listed, err := kadm.NewClient(admin).ListTopics(ctx)
	if err != nil {
		return source, fmt.Errorf("list the topics: %w", err)
	}
	var topics []string
	for _, topic := range listed.Names() {
		if !strings.HasPrefix(topic, "__") {
			topics = append(topics, topic)
		}
	}
	starts, err := kadm.NewClient(admin).ListStartOffsets(ctx, topics...)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return source, fmt.Errorf("the starts of the topics: %w", err)
	}
	ends, err := kadm.NewClient(admin).ListEndOffsets(ctx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return source, fmt.Errorf("the ends of the topics: %w", err)
	}
	from := map[string]map[int32]kgo.Offset{}
	left := map[string]map[int32]int64{}
	ends.Each(func(end kadm.ListedOffset) {
		start, _ := starts.Lookup(end.Topic, end.Partition)
		if end.Offset <= start.Offset {
			return
		}
		if from[end.Topic] == nil {
			from[end.Topic], left[end.Topic] = map[int32]kgo.Offset{}, map[int32]int64{}
		}
		from[end.Topic][end.Partition] = kgo.NewOffset().At(start.Offset)
		left[end.Topic][end.Partition] = end.Offset
	})
	if len(from) == 0 {
		return source, nil
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(from))
	if err != nil {
		return source, err
	}
	defer reader.Close()
	for len(left) > 0 {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			return source, fmt.Errorf("%d topics not read to their end: %w", len(left), ctx.Err())
		}
		fetches.EachRecord(func(record *kgo.Record) {
			source.Items++
			name := fmt.Sprintf("kafka %s/%d@%d", record.Topic, record.Partition, record.Offset)
			s.scan(name+" key", record.Key)
			s.scan(name+" value", record.Value)
			source.Bytes += int64(len(record.Key) + len(record.Value))
			for _, header := range record.Headers {
				s.scan(name+" header", []byte(header.Key))
				s.scan(name+" header", header.Value)
				source.Bytes += int64(len(header.Key) + len(header.Value))
			}
			if end, reading := left[record.Topic][record.Partition]; reading && record.Offset+1 >= end {
				delete(left[record.Topic], record.Partition)
				if len(left[record.Topic]) == 0 {
					delete(left, record.Topic)
				}
			}
		})
	}
	return source, nil
}

// scanTables copies every table of every schema but those of PostgreSQL
// itself, as the account of the stand, and searches its rows in the text
// form of COPY, where a bytea is hex. The tables of player-service must be
// among them, with rows.
func scanTables(ctx context.Context, s *scanner, dsn string) ([]canarySource, error) {
	if dsn == "" {
		return nil, errors.New(canaryDSNVariable + " is not set: `make load` takes it from .env")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New(canaryDSNVariable + " is not a connection string of PostgreSQL")
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("connect as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	rows, err := conn.Query(ctx, `
		SELECT schemaname, tablename FROM pg_tables
		WHERE schemaname NOT IN ('pg_catalog', 'information_schema') AND schemaname NOT LIKE 'pg\_toast%'
		ORDER BY 1, 2`)
	if err != nil {
		return nil, err
	}
	var tables [][2]string
	for rows.Next() {
		var schema, table string
		if err := rows.Scan(&schema, &table); err != nil {
			return nil, err
		}
		tables = append(tables, [2]string{schema, table})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var sources []canarySource
	total, players := int64(0), int64(-1)
	for _, t := range tables {
		name := t[0] + "." + t[1]
		source := canarySource{Name: "table " + name}
		reader, writer := io.Pipe()
		counter := &lineCounter{r: reader}
		var read int64
		done := make(chan error, 1)
		go func() {
			var err error
			read, err = s.stream(source.Name, counter)
			// Drain whatever follows an error, so that COPY never blocks.
			_, _ = io.Copy(io.Discard, reader)
			done <- err
		}()
		identifier := pgx.Identifier{t[0], t[1]}.Sanitize()
		_, copyErr := conn.PgConn().CopyTo(ctx, writer, "COPY (SELECT * FROM "+identifier+") TO STDOUT")
		_ = writer.Close()
		scanErr := <-done
		source.Bytes, source.Items = read, counter.lines
		if copyErr != nil || scanErr != nil {
			return append(sources, source), fmt.Errorf("copy %s: %w", name, errors.Join(copyErr, scanErr))
		}
		sources = append(sources, source)
		total += counter.lines
		if name == "player.players" {
			players = counter.lines
		}
	}
	switch {
	case total == 0:
		return sources, errors.New("no table has a row")
	case players < 0:
		return sources, errors.New("there is no table player.players: the place of the personal data was not searched")
	case players == 0:
		return sources, errors.New("the table player.players has no row: the place of the personal data holds nothing to search")
	}
	return sources, nil
}

// canaryDSNVariable is the connection string of the account of the stand,
// to PostgreSQL directly, which only the canary is given.
const canaryDSNVariable = "CANARY_POSTGRES_DSN"

// serviceLogs are the logs of the services of the run: the files the
// harness wrote their output to, base-<service>.log, but that of k6, which
// is no service.
func serviceLogs(base string) ([]string, error) {
	logs, err := filepath.Glob(base + "-*.log")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(logs, func(path string) bool { return strings.HasSuffix(path, "-k6.log") }), nil
}
