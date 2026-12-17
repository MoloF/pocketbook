package settlement

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	settlementv1 "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

const (
	win  = commonv1.Outcome_OUTCOME_WIN
	lose = commonv1.Outcome_OUTCOME_LOSE
	void = commonv1.Outcome_OUTCOME_VOID
)

// serviceTopics makes the topics of one run of the service, with its two
// consumers' dead-letter topics, and groups of their own.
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
	pool := theStand.NewPool(ctx, t, 10)
	dsn := pool.Config().ConnString()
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

// feed makes the records the service reads: bets of one brand on one
// market, and the market's results.
type feed struct {
	brand, match, market uuid.UUID
	selections           []uuid.UUID
}

func newFeed(selections int) feed {
	f := feed{brand: uuid.Must(uuid.NewV7()), match: uuid.Must(uuid.NewV7()), market: uuid.Must(uuid.NewV7())}
	for range selections {
		f.selections = append(f.selections, uuid.Must(uuid.NewV7()))
	}
	return f
}

// bet is the BetAccepted of a new bet of a new player on the selection, as
// a record keyed by the player.
func (f feed) bet(t *testing.T, topic string, selection int, stake, odds string) (*kgo.Record, *betv1.BetAccepted) {
	t.Helper()
	player := uuid.Must(uuid.NewV7()).String()
	event := &betv1.BetAccepted{
		Envelope:   &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:      uuid.Must(uuid.NewV7()).String(),
		PlayerId:   player,
		Selections: []*betv1.BetSelection{{SelectionId: f.selections[selection].String(), Odds: odds, OddsVersion: 1}},
		Stake:      stake,
		Currency:   "USD",
	}
	return record(t, topic, player, event), event
}

// void is the BetVoided of the bet, as a record keyed by its player.
func (f feed) void(t *testing.T, topic string, bet *betv1.BetAccepted) *kgo.Record {
	t.Helper()
	event := &betv1.BetVoided{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 2, BrandId: f.brand.String(), OccurredAt: timestamppb.Now()},
		BetId:    bet.GetBetId(),
		PlayerId: bet.GetPlayerId(),
	}
	return record(t, topic, bet.GetPlayerId(), event)
}

// result is the market's result by a version, the outcomes in its
// selections' order, as a record keyed by the match.
func (f feed) result(t *testing.T, topic string, version int64, outcomes ...commonv1.Outcome) *kgo.Record {
	t.Helper()
	event := &feedv1.ResultReported{
		Envelope: &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: version, OccurredAt: timestamppb.Now()},
		EventId:  f.match.String(),
		MarketId: f.market.String(),
	}
	for i, o := range outcomes {
		event.Results = append(event.Results, &feedv1.ResultReported_SelectionResult{SelectionId: f.selections[i].String(), Outcome: o})
	}
	return record(t, topic, f.match.String(), event)
}

// record is a contract event as a topic's record.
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

// countRows runs a count query on the service's database.
func countRows(ctx context.Context, t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// betsKept waits until the service has kept n bets.
func betsKept(ctx context.Context, t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	standtest.Eventually(t, 30*time.Second, "the bets kept", func() bool {
		return countRows(ctx, t, pool, `SELECT count(*) FROM settlement.bets`) >= n
	})
}

func formatSettled(version int64, o commonv1.Outcome, payout string) string {
	return fmt.Sprintf("v%d %s %s", version, o, payout)
}

// The service end to end on Kafka: accepted bets from bet.events and a
// result from feed.results give BetSettled on settlement.events, keyed by
// the player; a result that can never be applied goes to the dead-letter
// topic of feed.results with the reason, the group and the headers it came
// with, and the next result of the same key is applied.
func TestServe_settlesFromKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	tops := serviceTopics(ctx, t)
	pool := startService(ctx, t, tops)
	f := newFeed(2)
	winnerRecord, winner := f.bet(t, tops.bets, 0, "10", "2.5")
	loserRecord, loser := f.bet(t, tops.bets, 1, "10", "1.85")
	produce(ctx, t, winnerRecord, loserRecord)
	// Kafka keeps no order between two topics: the results are written
	// once the bets are kept, so that version 1 finds them.
	betsKept(ctx, t, pool, 2)

	// Version 1, then the same version with other outcomes, then version 2:
	// one key, so they are processed in this order.
	undecodable := &kgo.Record{
		Topic: tops.results, Key: []byte(f.match.String()), Value: []byte("not a protobuf message \xff\xff"),
		Headers: []kgo.RecordHeader{
			{Key: kafkax.HeaderEventType, Value: []byte("pocketbook.feed.v1.ResultReported")},
			{Key: kafkax.HeaderTraceParent, Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")},
		},
	}
	produce(ctx, t,
		f.result(t, tops.results, 1, win, lose),
		f.result(t, tops.results, 1, void, win),
		undecodable,
		f.result(t, tops.results, 2, lose, win),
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
		if header(r, kafkax.HeaderDLQGroup) != tops.resultsGroup || string(r.Key) != f.match.String() {
			t.Errorf("dead letter %d of the group %q under the key %q, want %q and %q", i, header(r, kafkax.HeaderDLQGroup), r.Key, tops.resultsGroup, f.match)
		}
	}
	if header(dead[1], kafkax.HeaderTraceParent) == "" {
		t.Error("the dead letter lost the headers it came with")
	}
}

// bet.events end to end: a BetVoided that comes before the result keeps its
// bet from being settled, and a BetAccepted that can never be read goes to
// the dead-letter topic of bet.events with its reason and group, while the
// other bets of the market are settled.
func TestServe_betEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	tops := serviceTopics(ctx, t)
	pool := startService(ctx, t, tops)
	f := newFeed(1)
	keptRecord, kept := f.bet(t, tops.bets, 0, "10", "2.5")
	voidedRecord, voided := f.bet(t, tops.bets, 0, "10", "2.5")
	invalidRecord, invalid := f.bet(t, tops.bets, 0, "10", "1")
	produce(ctx, t, keptRecord, voidedRecord, invalidRecord)
	betsKept(ctx, t, pool, 2)
	produce(ctx, t, f.void(t, tops.bets, voided))
	standtest.Eventually(t, 30*time.Second, "the bet voided", func() bool {
		return countRows(ctx, t, pool, `SELECT count(*) FROM settlement.bets WHERE voided_at IS NOT NULL`) == 1
	})

	produce(ctx, t, f.result(t, tops.results, 1, win))
	settled := readUntil(ctx, t, tops.settlements, func(records []*kgo.Record) bool { return len(records) >= 1 })
	event := &settlementv1.BetSettled{}
	if err := proto.Unmarshal(settled[0].Value, event); err != nil {
		t.Fatal(err)
	}
	if event.GetBetId() != kept.GetBetId() {
		t.Errorf("BetSettled of %s, want the bet that was not voided, %s", event.GetBetId(), kept.GetBetId())
	}
	// One page settles both bets of the selection, so the voided one would
	// be settled by now.
	if n := countRows(ctx, t, pool, `SELECT count(*) FROM settlement.settlements WHERE bet_id = $1`, voided.GetBetId()); n != 0 {
		t.Errorf("the voided bet has %d settlements, want none", n)
	}

	dead := readUntil(ctx, t, tops.bets+kafkax.DLQSuffix, func(records []*kgo.Record) bool { return len(records) >= 1 })
	if reason := header(dead[0], kafkax.HeaderDLQReason); !strings.Contains(reason, "has the odds") {
		t.Errorf("the dead letter has the reason %q, want one about its odds", reason)
	}
	if header(dead[0], kafkax.HeaderDLQGroup) != tops.betsGroup || string(dead[0].Key) != invalid.GetPlayerId() {
		t.Errorf("the dead letter of the group %q under the key %q, want %q and %q",
			header(dead[0], kafkax.HeaderDLQGroup), dead[0].Key, tops.betsGroup, invalid.GetPlayerId())
	}
}

// A failure that may pass is no reason for the dead-letter topic. The
// handler of a result waits for a lock another transaction holds on the
// results, and its query is cancelled there: an error of the database. The
// result is tried again in place and applied once the lock is let go, and
// feed.results.dlq stays empty.
func TestServe_temporaryFailureRetried(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	tops := serviceTopics(ctx, t)
	pool := startService(ctx, t, tops)
	f := newFeed(1)
	betRecord, bet := f.bet(t, tops.bets, 0, "10", "2.5")
	produce(ctx, t, betRecord)
	betsKept(ctx, t, pool, 1)

	holder, err := pool.Begin(ctx)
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
	produce(ctx, t, f.result(t, tops.results, 1, win))
	standtest.Eventually(t, 30*time.Second, "the handler of the result to wait for the lock", func() bool {
		var cancelled bool
		err := pool.QueryRow(ctx, `
			SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(pid))`, holderPID).Scan(&cancelled)
		if err != nil {
			t.Fatal(err)
		}
		return cancelled
	})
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

// Each rule of the configuration is reported under its variable's name.
func TestValidate(t *testing.T) {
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
