package canary

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	// tokenLetters is the alphabet of the token; tokenLength its length,
	// prefix included. Twenty characters leave a stable core of 24
	// characters of base64 at every shift.
	tokenLetters = "abcdefghijklmnopqrstuvwxyz0123456789"
	tokenPrefix  = "pii"
	tokenLength  = 20
	// canaryTimeout bounds the whole search.
	canaryTimeout = 5 * time.Minute
)

// DSNVariable holds the stand account's connection string, to PostgreSQL
// directly, which only the canary is given.
const DSNVariable = "CANARY_POSTGRES_DSN"

// NewToken returns a fresh run marker.
func NewToken() (string, error) {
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

// Canary is one run's canary: the token every player carries in its
// personal values, and where the run starts in the span file current at its
// start, so that only what the run wrote is read. A hit fails the budget
// pii_canary_hits; a source with nothing in it fails the run, since a search
// there proves nothing.
type Canary struct {
	Token    string
	spansDir string
	// spansFrom is where the frames of this run start in the span file that
	// was current when the run started.
	spansFrom int64
}

// Start deletes the span files earlier runs left, but the current
// one, which the Collector holds open, and notes where this run starts in
// it.
func Start(token, spansDir string) (*Canary, error) {
	entries, err := os.ReadDir(spansDir)
	if err != nil {
		return nil, fmt.Errorf("the directory of the spans %s: %w; `make up` makes it", spansDir, err)
	}
	c := &Canary{Token: token, spansDir: spansDir}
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

// Sources is where the canary looks.
type Sources struct {
	// logs are the logs of the services of the run.
	Logs []string
	// broker is the Kafka of the stand.
	Broker string
	// dsn is the account of the stand, to PostgreSQL directly.
	DSN string
	// keycloak is the command that writes the files of the database of
	// Keycloak to its output: the second place of personal data, which
	// keeps a login of a player and nothing personal.
	Keycloak []string
	// logins are the logins, the player_ids, the run made in Keycloak: the
	// database read must hold one of them at least, or it is not the one
	// the run wrote to. None given, none is looked for.
	Logins []string
	// keycloakLog is the command that writes the log of Keycloak, of its
	// container, to its output.
	KeycloakLog []string
}

// Outcome is what the canary found.
type Outcome struct {
	Hits  int   `json:"hits"`
	Shown []Hit `json:"hits_shown,omitempty"`
	// Forms is how many forms of the token were searched for.
	Forms   int      `json:"forms"`
	Sources []Source `json:"sources"`
	// SpanBytesWritten is what the Collector wrote to its files during the
	// run: the disk a run costs.
	SpanBytesWritten int64 `json:"span_bytes_written"`
	// PlayerSpanFrames counts the frames of spans that hold spans of
	// player-service.
	PlayerSpanFrames int64 `json:"player_span_frames"`
}

// Search runs the canary over every source. failures are the sources that
// could not be read or held nothing; the outcome holds what was found.
func (c *Canary) Search(ctx context.Context, sources Sources) (Outcome, []string) {
	ctx, cancel := context.WithTimeout(ctx, canaryTimeout)
	defer cancel()
	scan := newScanner(c.Token)
	search := &canarySearch{canary: c, scanner: scan, outcome: Outcome{Forms: len(scan.forms)}}

	search.searchLogs(sources.Logs)
	search.searchSpans()
	search.searchKafka(ctx, sources.Broker)
	search.searchTables(ctx, sources.DSN)
	search.searchKeycloak(ctx, sources)

	search.outcome.Hits, search.outcome.Shown = scan.hits, scan.shown
	return search.outcome, search.failures
}

// canarySearch gathers what one search found, source by source.
type canarySearch struct {
	canary   *Canary
	scanner  *scanner
	outcome  Outcome
	failures []string
}

func (s *canarySearch) fail(format string, args ...any) {
	s.failures = append(s.failures, "canary: "+fmt.Sprintf(format, args...))
}

func (s *canarySearch) searchLogs(logs []string) {
	if len(logs) == 0 {
		s.fail("no log of a service to search")
	}
	for _, path := range logs {
		source, err := scanLog(s.scanner, path)
		s.outcome.Sources = append(s.outcome.Sources, source)
		switch {
		case err != nil:
			s.fail("the log %s: %v", source.Name, err)
		case source.Bytes == 0:
			s.fail("the log %s is empty", source.Name)
		}
	}
}

func (s *canarySearch) searchSpans() {
	spans, written, ofPlayer, err := s.canary.scanSpans(s.scanner)
	s.outcome.Sources = append(s.outcome.Sources, spans)
	s.outcome.SpanBytesWritten, s.outcome.PlayerSpanFrames = written, ofPlayer
	switch {
	case err != nil:
		s.fail("the spans: %v", err)
	case written <= 0 || spans.Items == 0:
		s.fail("the Collector wrote no span to %s during the run", s.canary.spansDir)
	case ofPlayer == 0:
		s.fail("no span of player-service among the %d frames the Collector wrote during the run", spans.Items)
	}
}

func (s *canarySearch) searchKafka(ctx context.Context, broker string) {
	var kafka Source
	err := errors.New("no broker to read")
	if broker != "" {
		kafka, err = scanKafka(ctx, s.scanner, broker)
	}
	s.outcome.Sources = append(s.outcome.Sources, kafka)
	switch {
	case err != nil:
		s.fail("Kafka: %v", err)
	case kafka.Items == 0:
		s.fail("Kafka has no message")
	}
}

func (s *canarySearch) searchTables(ctx context.Context, dsn string) {
	tables, err := scanTables(ctx, s.scanner, dsn)
	s.outcome.Sources = append(s.outcome.Sources, tables...)
	if err != nil {
		s.fail("PostgreSQL: %v", err)
	}
}

// searchKeycloak searches the second place that knows the players: the files
// of its database, read in its container, and the log of that container.
func (s *canarySearch) searchKeycloak(ctx context.Context, sources Sources) {
	logins := newFinder(sources.Logins)
	keycloak, err := scanCommand(ctx, s.scanner, "keycloak", sources.Keycloak, logins)
	s.outcome.Sources = append(s.outcome.Sources, keycloak)
	switch {
	case err != nil:
		s.fail("the database of Keycloak: %v", err)
	case keycloak.Bytes == 0:
		s.fail("the database of Keycloak is empty")
	case len(sources.Logins) > 0 && !logins.found:
		s.fail("the database of Keycloak holds none of the %d logins of the run: it is not the database the run wrote to", len(sources.Logins))
	}

	keycloakLog, err := scanCommand(ctx, s.scanner, "keycloak log", sources.KeycloakLog, nil)
	s.outcome.Sources = append(s.outcome.Sources, keycloakLog)
	switch {
	case err != nil:
		s.fail("the log of Keycloak: %v", err)
	case keycloakLog.Bytes == 0:
		s.fail("the log of Keycloak is empty")
	}
}

// ServiceLogs are the logs of the services of the run: the files the
// harness wrote their output to, base-<service>.log, but that of k6, which
// is no service.
func ServiceLogs(base string) ([]string, error) {
	logs, err := filepath.Glob(base + "-*.log")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(logs, func(path string) bool { return strings.HasSuffix(path, "-k6.log") }), nil
}
