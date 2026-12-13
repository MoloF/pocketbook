package settlement

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
)

// serviceTopics makes the topics of one run of the service, with the
// dead-letter topics of its two consumers, and groups of their own.
func serviceTopics(ctx context.Context, t *testing.T) topics {
	t.Helper()
	const partitions = 3
	made := topics{
		results:     theStand.NewTopic(ctx, t, partitions),
		bets:        theStand.NewTopic(ctx, t, partitions),
		settlements: theStand.NewTopic(ctx, t, partitions),
	}
	made.resultsGroup = "settlement-results-" + made.results
	made.betsGroup = "settlement-bets-" + made.bets
	theStand.CreateTopic(ctx, t, made.results+kafkax.DLQSuffix, partitions)
	theStand.CreateTopic(ctx, t, made.bets+kafkax.DLQSuffix, partitions)
	return made
}

// startService runs the service on a database and topics of the test until
// the test ends, and returns a pool on its database.
func startService(ctx context.Context, t *testing.T, tops topics) *pgxpool.Pool {
	t.Helper()
	dsn := theStand.NewDatabase(ctx, t)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	cfg := Config{
		AdminAddr:            "127.0.0.1:0",
		TracesEndpoint:       "http://127.0.0.1:1/v1/traces",
		ShutdownTimeout:      10 * time.Second,
		PostgresDSN:          dsn,
		PostgresPoolMaxConns: 10,
		KafkaBrokers:         theStand.KafkaBrokers(t),
		BatchSize:            200,
		ResultHandlers:       2,
		BetHandlers:          4,
		topics:               tops,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	var listenConfig net.ListenConfig
	admin, err := listenConfig.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(runCtx, cfg, admin) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("the service stopped with: %v", err)
		}
	})
	return pool
}

// produce writes the records and waits for the broker to take them.
func produce(ctx context.Context, t *testing.T, records ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// record is an event of the contracts as a record of the topic.
func record(t *testing.T, topic, key string, event proto.Message) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{
		Topic: topic, Key: []byte(key), Value: value,
		Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(event.ProtoReflect().Descriptor().FullName())}},
	}
}

// readUntil reads the topic from its start until done says it has seen
// enough, or fails the test after a deadline in seconds.
func readUntil(ctx context.Context, t *testing.T, topic string, done func(records []*kgo.Record) bool) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var records []*kgo.Record
	for !done(records) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("%s: %d records read before the deadline, not what the test waits for", topic, len(records))
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func header(r *kgo.Record, name string) string {
	for _, h := range r.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}

// The service end to end on Kafka: accepted bets from bet.events and a
// result from feed.results give BetSettled on settlement.events, keyed by the
// player (AC-01); a result that can never be applied goes to the
// dead-letter topic of feed.results with the reason, the group and the
// headers it came with, and the next result of the same key is applied
// (AC-04).
func TestServiceSettlesBetsFromKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	tops := serviceTopics(ctx, t)
	f := &fixture{t: t, ctx: ctx, brand: uuid.Must(uuid.NewV7())}
	f.pool = startService(ctx, t, tops)
	m := newMarket(2)
	winner := f.acceptedEvent(m.selections[0], "10", "2.5")
	loser := f.acceptedEvent(m.selections[1], "10", "1.85")
	produce(ctx, t,
		record(t, tops.bets, winner.GetPlayerId(), winner),
		record(t, tops.bets, loser.GetPlayerId(), loser),
	)
	// Kafka keeps no order between two topics: the results are written
	// once the bets are kept, so that version 1 finds them.
	for deadline := time.Now().Add(30 * time.Second); f.count(`SELECT count(*) FROM settlement.bets`) < 2; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the bets were not kept within 30 s")
		}
	}

	// Version 1, then the same version with other outcomes, then version 2:
	// one key, so they are processed in this order.
	twice := m.result(1, void, win)
	undecodable := &kgo.Record{
		Topic: tops.results, Key: []byte(m.match.String()), Value: []byte("not a protobuf message \xff\xff"),
		Headers: []kgo.RecordHeader{
			{Key: kafkax.HeaderEventType, Value: []byte("pocketbook.feed.v1.ResultReported")},
			{Key: kafkax.HeaderTraceParent, Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")},
		},
	}
	produce(ctx, t,
		record(t, tops.results, m.match.String(), m.result(1, win, lose)),
		record(t, tops.results, m.match.String(), twice),
		undecodable,
		record(t, tops.results, m.match.String(), m.result(2, lose, win)),
	)

	settled := readUntil(ctx, t, tops.settlements, func(records []*kgo.Record) bool { return len(records) >= 4 })
	got := map[string]string{}
	for _, r := range settled {
		event := &settlementv1.BetSettled{}
		if err := proto.Unmarshal(r.Value, event); err != nil {
			t.Fatal(err)
		}
		if string(r.Key) != event.GetPlayerId() || header(r, kafkax.HeaderEventType) != "pocketbook.settlement.v1.BetSettled" {
			t.Errorf("BetSettled of %s under the key %q and the type %q", event.GetBetId(), r.Key, header(r, kafkax.HeaderEventType))
		}
		got[event.GetBetId()] += formatSettled(event.GetResultVersion(), event.GetOutcome(), event.GetTargetPayout()) + "; "
	}
	want := map[string]string{
		winner.GetBetId(): formatSettled(1, win, "25") + "; " + formatSettled(2, lose, "0") + "; ",
		loser.GetBetId():  formatSettled(1, lose, "0") + "; " + formatSettled(2, win, "18.5") + "; ",
	}
	for bet, settlements := range want {
		if got[bet] != settlements {
			t.Errorf("the bet %s: %q, want %q", bet, got[bet], settlements)
		}
	}

	dead := readUntil(ctx, t, tops.results+kafkax.DLQSuffix, func(records []*kgo.Record) bool { return len(records) >= 2 })
	reasons := []string{"comes again with", "decode pocketbook.feed.v1.ResultReported"}
	for i, r := range dead {
		if !strings.Contains(header(r, kafkax.HeaderDLQReason), reasons[i]) {
			t.Errorf("dead letter %d has the reason %q, want one with %q", i, header(r, kafkax.HeaderDLQReason), reasons[i])
		}
		if header(r, kafkax.HeaderDLQGroup) != tops.resultsGroup || string(r.Key) != m.match.String() {
			t.Errorf("dead letter %d of the group %q under the key %q, want %q and %q", i, header(r, kafkax.HeaderDLQGroup), r.Key, tops.resultsGroup, m.match)
		}
	}
	if header(dead[1], kafkax.HeaderTraceParent) == "" {
		t.Error("the dead letter lost the headers it came with")
	}
}

// recordsIn counts the records written to every partition of the topic.
func recordsIn(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	ends.Each(func(end kadm.ListedOffset) { total += end.Offset })
	return total
}

// AC-04: a failure that may pass is no reason for the dead-letter topic. The
// handler of a result waits for a lock another transaction holds on the
// results, and its query is cancelled there: an error of the database. The
// result is tried again in place and applied once the lock is let go, and
// feed.results.dlq stays empty.
func TestServiceTriesATemporaryFailureAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	tops := serviceTopics(ctx, t)
	f := &fixture{t: t, ctx: ctx, brand: uuid.Must(uuid.NewV7())}
	f.pool = startService(ctx, t, tops)
	m := newMarket(1)
	bet := f.acceptedEvent(m.selections[0], "10", "2.5")
	produce(ctx, t, record(t, tops.bets, bet.GetPlayerId(), bet))
	for deadline := time.Now().Add(30 * time.Second); f.count(`SELECT count(*) FROM settlement.bets`) < 1; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the bet was not kept within 30 s")
		}
	}

	holder, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	var holderPID int
	if err := holder.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, `LOCK TABLE settlement.results IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	produce(ctx, t, record(t, tops.results, m.match.String(), m.result(1, win)))
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var cancelled bool
		err := f.pool.QueryRow(ctx, `
			SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&cancelled)
		if err != nil {
			t.Fatal(err)
		}
		if cancelled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the handler of the result did not wait for the lock within 30 s")
		}
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	settled := readUntil(ctx, t, tops.settlements, func(records []*kgo.Record) bool { return len(records) >= 1 })
	event := &settlementv1.BetSettled{}
	if err := proto.Unmarshal(settled[0].Value, event); err != nil {
		t.Fatal(err)
	}
	if event.GetBetId() != bet.GetBetId() || event.GetResultVersion() != 1 || event.GetTargetPayout() != "25" {
		t.Errorf("BetSettled of %s by version %d with %s, want %s by version 1 with 25", event.GetBetId(), event.GetResultVersion(), event.GetTargetPayout(), bet.GetBetId())
	}
	if n := recordsIn(ctx, t, tops.results+kafkax.DLQSuffix); n != 0 {
		t.Errorf("%d messages in the dead-letter topic of the results, want none", n)
	}
}

// The rules of the configuration, each under the name of its variable.
func TestConfigValidate(t *testing.T) {
	valid := Config{
		AdminAddr: "127.0.0.1:8088", ShutdownTimeout: 10 * time.Second, PostgresPoolMaxConns: 10,
		KafkaBrokers: []string{"localhost:9092"}, BatchSize: 200, ResultHandlers: 2, BetHandlers: 4,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("the defaults: %v", err)
	}
	for _, tt := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{name: "no address", change: func(c *Config) { c.AdminAddr = "" }, want: "SETTLEMENT_ADMIN_ADDR"},
		{name: "no time to stop", change: func(c *Config) { c.ShutdownTimeout = 0 }, want: "SETTLEMENT_SHUTDOWN_TIMEOUT"},
		{name: "a pool of no connection", change: func(c *Config) { c.PostgresPoolMaxConns = 0 }, want: "SETTLEMENT_POSTGRES_POOL_MAX_CONNS"},
		{name: "no broker", change: func(c *Config) { c.KafkaBrokers = nil }, want: "SETTLEMENT_KAFKA_BROKERS"},
		{name: "an empty page", change: func(c *Config) { c.BatchSize = 0 }, want: "SETTLEMENT_BATCH_SIZE"},
		{name: "no handler of the results", change: func(c *Config) { c.ResultHandlers = 0 }, want: "SETTLEMENT_RESULT_HANDLERS"},
		{name: "no handler of the bets", change: func(c *Config) { c.BetHandlers = 0 }, want: "SETTLEMENT_BET_HANDLERS"},
		{name: "handlers that leave the relay no connection", change: func(c *Config) { c.BetHandlers = 7 }, want: "do not fit into a pool of 10"},
		{name: "handlers that leave a scrape of /metrics no connection", change: func(c *Config) { c.BetHandlers = 6 }, want: "do not fit into a pool of 10"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Validate = %v, want an error with %q", err, tt.want)
			}
		})
	}
	// The handlers, the outbox and a scrape fill the pool exactly: allowed.
	full := valid
	full.BetHandlers = 5
	if err := full.Validate(); err != nil {
		t.Errorf("2 + 5 handlers, the outbox and a scrape in a pool of 10: %v", err)
	}
}
