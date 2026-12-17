package canary

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// scanLog searches a log file.
func scanLog(s *scanner, path string) (Source, error) {
	source := Source{Name: filepath.Base(path)}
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

// scanCommand searches what a command writes to its output: the files of
// the database of Keycloak, read in its container, or its log. Its errors
// are not kept: they could quote what it read. A finder given sees the
// output too.
func scanCommand(ctx context.Context, s *scanner, name string, command []string, also *finder) (Source, error) {
	source := Source{Name: name}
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

// KeycloakDatabase is the command that writes the stand's Keycloak database
// files, H2 in its development mode, to its output.
func KeycloakDatabase(composeFile, envFile string) []string {
	return []string{"docker", "compose", "--env-file", envFile, "--file", composeFile,
		"exec", "-T", "keycloak", "sh", "-c", "cat /opt/keycloak/data/h2/*.db"}
}

// KeycloakLog is the command that writes the stand's Keycloak container log
// to its output.
func KeycloakLog(composeFile, envFile string) []string {
	return []string{"docker", "compose", "--env-file", envFile, "--file", composeFile, "logs", "--no-color", "keycloak"}
}

// scanKafka reads every topic on the stand but the broker's own, from each
// partition's start to its end as it is now, and searches every message's
// key, value and headers.
func scanKafka(ctx context.Context, s *scanner, broker string) (Source, error) {
	source := Source{Name: "kafka"}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return source, err
	}
	defer client.Close()
	from, left, err := kafkaRange(ctx, kadm.NewClient(client))
	if err != nil {
		return source, err
	}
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
			scanRecord(s, &source, record)
			left.read(record)
		})
	}
	return source, nil
}

// scanRecord searches the key, the value and the headers of one message.
func scanRecord(s *scanner, source *Source, record *kgo.Record) {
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
}

// topicsLeft are the partitions the canary has yet to read to their end, by
// topic: the offset each of them ends at.
type topicsLeft map[string]map[int32]int64

// read takes one message off the partitions left to read, and forgets a
// topic once every partition of it has been read to its end.
func (t topicsLeft) read(record *kgo.Record) {
	if end, reading := t[record.Topic][record.Partition]; reading && record.Offset+1 >= end {
		delete(t[record.Topic], record.Partition)
		if len(t[record.Topic]) == 0 {
			delete(t, record.Topic)
		}
	}
}

// kafkaRange is where every partition the canary reads starts and ends. A
// partition whose end is its start holds nothing and is left out.
func kafkaRange(ctx context.Context, admin *kadm.Client) (map[string]map[int32]kgo.Offset, topicsLeft, error) {
	topics, err := standTopics(ctx, admin)
	if err != nil {
		return nil, nil, err
	}
	starts, err := admin.ListStartOffsets(ctx, topics...)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("the starts of the topics: %w", err)
	}
	ends, err := admin.ListEndOffsets(ctx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("the ends of the topics: %w", err)
	}
	from := map[string]map[int32]kgo.Offset{}
	left := topicsLeft{}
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
	return from, left, nil
}

// standTopics are the topics of the stand, those of the broker itself aside.
func standTopics(ctx context.Context, admin *kadm.Client) ([]string, error) {
	listed, err := admin.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the topics: %w", err)
	}
	var topics []string
	for _, topic := range listed.Names() {
		if !strings.HasPrefix(topic, "__") {
			topics = append(topics, topic)
		}
	}
	return topics, nil
}

// scanTables copies every table in every schema but PostgreSQL's own, as the
// stand's account, and searches its rows in COPY's text form, where a bytea
// is hex. player-service's tables must be among them, with rows.
func scanTables(ctx context.Context, s *scanner, dsn string) ([]Source, error) {
	if dsn == "" {
		return nil, errors.New(DSNVariable + " is not set: `make load` takes it from .env")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New(DSNVariable + " is not a connection string of PostgreSQL")
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("connect as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	tables, err := standTables(ctx, conn)
	if err != nil {
		return nil, err
	}

	var sources []Source
	total, players := int64(0), int64(-1)
	for _, t := range tables {
		source, err := copyTable(ctx, s, conn, t[0], t[1])
		if err != nil {
			return append(sources, source), err
		}
		sources = append(sources, source)
		total += source.Items
		if source.Name == "table player.players" {
			players = source.Items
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

// standTables are the schema and name of every table on the stand,
// PostgreSQL's own aside.
func standTables(ctx context.Context, conn *pgx.Conn) ([][2]string, error) {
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
	return tables, nil
}

// copyTable copies one table to the scanner and counts its rows. The
// scanning runs while COPY writes, and drains whatever follows an error, so
// that COPY never blocks on a full pipe.
func copyTable(ctx context.Context, s *scanner, conn *pgx.Conn, schema, table string) (Source, error) {
	name := schema + "." + table
	source := Source{Name: "table " + name}
	reader, writer := io.Pipe()
	counter := &lineCounter{r: reader}
	var read int64
	done := make(chan error, 1)
	go func() {
		var err error
		read, err = s.stream(source.Name, counter)
		_, _ = io.Copy(io.Discard, reader)
		done <- err
	}()
	identifier := pgx.Identifier{schema, table}.Sanitize()
	_, copyErr := conn.PgConn().CopyTo(ctx, writer, "COPY (SELECT * FROM "+identifier+") TO STDOUT")
	_ = writer.Close()
	scanErr := <-done
	source.Bytes, source.Items = read, counter.lines
	if copyErr != nil || scanErr != nil {
		return source, fmt.Errorf("copy %s: %w", name, errors.Join(copyErr, scanErr))
	}
	return source, nil
}
