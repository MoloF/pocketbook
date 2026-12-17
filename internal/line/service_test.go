package line

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The service against Kafka and Redis: what it writes to line.odds, how it
// reads it back after a restart, and the catalog it keeps.

// oddsOf lists the updates of the feed as the events publish takes.
func oddsOf(updates ...*feedv1.OddsReceived) []interface {
	proto.Message
	GetEventId() string
} {
	events := make([]interface {
		proto.Message
		GetEventId() string
	}, len(updates))
	for i, u := range updates {
		events[i] = u
	}
	return events
}

// lineStates reads the states of the line out of the records of line.odds;
// a tombstone is a nil state.
func lineStates(t *testing.T, records []*kgo.Record) map[string][]*linev1.LineUpdated {
	t.Helper()
	states := map[string][]*linev1.LineUpdated{}
	for _, record := range records {
		key := string(record.Key)
		if record.Value == nil {
			states[key] = append(states[key], nil)
			continue
		}
		update := &linev1.LineUpdated{}
		if err := proto.Unmarshal(record.Value, update); err != nil {
			t.Fatal(err)
		}
		states[key] = append(states[key], update)
	}
	return states
}

// T-0011 AC-04: line-service writes the line to line.odds and stops; a new
// one reads the same line back from the topic, without the selections of a
// forgotten market, and only then reads the feed. The feed sent again while
// the service was away writes nothing to line.odds when the new one reads
// it, and fresh odds of a selection get the next version of the line. Were
// the feed read before the line, the repeats would meet an empty line and be
// written again.
func TestLineIsReadBackAfterARestart(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)

	m := newMatch()
	sent := time.Now()
	open0 := []*feedv1.OddsReceived{m.odds(0, 0, "2.00", 1, sent), m.odds(0, 1, "2.00", 1, sent), m.odds(0, 0, "2.50", 2, sent)}
	closing := []*feedv1.OddsReceived{m.odds(1, 0, "2.00", 1, sent), m.odds(1, 1, "2.00", 1, sent)}

	first := startService(t, cfg)
	publish(ctx, t, made.odds, oddsOf(append(slices.Clone(open0), closing...)...)...)
	standtest.Eventually(t, waitTimeout, "the five states in line.odds", func() bool { return recordsOf(ctx, t, made.line) == 5 })
	publish(ctx, t, made.results, m.result(1))
	// The two closed states, and removeAfter later the two tombstones.
	standtest.Eventually(t, waitTimeout, "the closed market forgotten", func() bool { return recordsOf(ctx, t, made.line) == 9 })
	first.stop(t)

	// While the service is away the feed sends the odds of the open market
	// again, with the versions they had and sent now; the odds of the
	// forgotten market come late, as they were sent; then fresh odds of a
	// selection. All of it has the key of the match and is read in this
	// order.
	var again []*feedv1.OddsReceived
	for _, update := range open0 {
		repeat := proto.Clone(update).(*feedv1.OddsReceived)
		repeat.Envelope.EventId, repeat.Envelope.OccurredAt = uuid.Must(uuid.NewV7()).String(), timestamppb.Now()
		again = append(again, repeat)
	}
	again = append(again, closing...)
	again = append(again, m.odds(0, 1, "3.00", 2, time.Now()))
	publish(ctx, t, made.odds, oddsOf(again...)...)

	second := startService(t, cfg)
	standtest.Eventually(t, waitTimeout, "the fresh odds in line.odds", func() bool { return recordsOf(ctx, t, made.line) >= 10 })
	// Time for a stray write of the repeats to land.
	time.Sleep(time.Second)
	if got := recordsOf(ctx, t, made.line); got != 10 {
		t.Fatalf("line.odds holds %d records, want 10: the feed sent again wrote %d", got, got-10)
	}
	if got, _ := second.metric(t, "line_selections"); got != 2 {
		t.Errorf("line_selections = %v after the restart, want the 2 selections of the open market", got)
	}
	// The repeats are stale, the odds of the forgotten market late: two
	// counters, so that a service away for long shows as such.
	if got, _ := second.metric(t, "line_stale_updates_total"); got != 3 {
		t.Errorf("line_stale_updates_total = %v, want the 3 repeats of the open market", got)
	}
	if got, _ := second.metric(t, "line_late_updates_total"); got != 2 {
		t.Errorf("line_late_updates_total = %v, want the 2 late odds of the forgotten market", got)
	}

	states := lineStates(t, readTopic(ctx, t, made.line, 10))
	fresh := states[m.selections[0][1].String()]
	last := fresh[len(fresh)-1]
	if last.GetEnvelope().GetEntityVersion() != 2 || last.GetFeedVersion() != 2 || last.GetOdds() != "2.85" || last.GetMarketStatus() != open {
		t.Errorf("the fresh odds were written as %v, want version 2 of the line, version 2 of the feed, 2.85, open", last)
	}
	for j := range 2 {
		forgotten := states[m.selections[1][j].String()]
		if len(forgotten) != 3 || forgotten[1].GetMarketStatus() != closed || forgotten[2] != nil {
			t.Errorf("selection %d of the closed market has %v in line.odds, want open, closed and a tombstone", j, forgotten)
		}
	}
}

// T-0011 AC-05: the catalog in Redis names exactly the matches of the line
// with the status of every market; a result closes a market in it, and a
// match whose markets are forgotten leaves it. A restart writes the whole
// catalog again and takes out what the line does not have. The ACL user of
// line-service may do nothing but that.
func TestCatalogIsKeptInRedis(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	admin := redisAs(t, "admin")

	leftOver := uuid.Must(uuid.NewV7())
	putInCatalog(ctx, t, admin, leftOver)

	service := startService(t, cfg)
	a, b := newMatch(), newMatch()
	now := time.Now()
	for _, m := range []match{a, b} {
		var updates []*feedv1.OddsReceived
		for i := range 2 {
			for j := range 2 {
				updates = append(updates, m.odds(i, j, "2.00", 1, now))
			}
		}
		publish(ctx, t, made.odds, oddsOf(updates...)...)
	}
	standtest.Eventually(t, waitTimeout, "both matches open in the catalog, and nothing else", func() bool {
		return catalogIs(ctx, t, admin, map[match][2]linev1.MarketStatus{a: {open, open}, b: {open, open}})
	})
	if exists, err := admin.Exists(ctx, catalogEventPrefix+leftOver.String()).Result(); err != nil || exists != 0 {
		t.Errorf("the entry of a match an earlier run left is still there: %d, %v", exists, err)
	}

	publish(ctx, t, made.results, a.result(1))
	standtest.Eventually(t, waitTimeout, "the market with its result closed in the catalog", func() bool {
		return catalogIs(ctx, t, admin, map[match][2]linev1.MarketStatus{a: {open, closed}, b: {open, open}})
	})
	publish(ctx, t, made.results, b.result(0), b.result(1))
	standtest.Eventually(t, waitTimeout, "the match whose markets were forgotten out of the catalog", func() bool {
		return catalogIs(ctx, t, admin, map[match][2]linev1.MarketStatus{a: {open}})
	})
	service.stop(t)

	// Somebody else's match in the index while the service is away.
	stranger := uuid.Must(uuid.NewV7())
	putInCatalog(ctx, t, admin, append(indexOf(ctx, t, admin), stranger)...)
	startService(t, cfg)
	standtest.Eventually(t, waitTimeout, "the index written anew without the stranger", func() bool {
		return !slices.Contains(indexOf(ctx, t, admin), stranger)
	})
	if exists, _ := admin.Exists(ctx, catalogEventPrefix+stranger.String()).Result(); exists != 0 {
		t.Error("the entry of the stranger is still there after the restart")
	}

	// The user of line-service: the keys of the catalog and nothing else.
	user := redisAs(t, "line")
	if err := user.Set(ctx, "other:key", "x", 0).Err(); !isNoPerm(err) {
		t.Errorf("SET other:key as line = %v, want NOPERM", err)
	}
	if err := user.Get(ctx, "other:key").Err(); !isNoPerm(err) {
		t.Errorf("GET other:key as line = %v, want NOPERM", err)
	}
	if err := user.FlushAll(ctx).Err(); !isNoPerm(err) {
		t.Errorf("FLUSHALL as line = %v, want NOPERM", err)
	}
	if err := user.ConfigGet(ctx, "maxmemory").Err(); !isNoPerm(err) {
		t.Errorf("CONFIG GET as line = %v, want NOPERM", err)
	}
}

// Odds the line can never take go to the dead-letter topic of the feed, and
// the odds after them are applied.
func TestOddsTheLineCannotTakeGoToTheDeadLetterTopic(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	startService(t, testConfig(t, made))

	m := newMatch()
	now := time.Now()
	publish(ctx, t, made.odds, oddsOf(m.odds(0, 0, "1.00", 1, now), m.odds(0, 0, "evens", 1, now), m.odds(0, 1, "2.00", 1, now))...)
	standtest.Eventually(t, waitTimeout, "the valid odds in line.odds", func() bool { return recordsOf(ctx, t, made.line) == 1 })
	standtest.Eventually(t, waitTimeout, "two messages in the dead-letter topic", func() bool { return recordsOf(ctx, t, made.odds+kafkax.DLQSuffix) == 2 })
}

// putInCatalog writes an index of the given matches and an entry of each, as
// an earlier run or somebody else could have left them.
func putInCatalog(ctx context.Context, t *testing.T, admin *redis.Client, matches ...uuid.UUID) {
	t.Helper()
	index := &linev1.CatalogIndex{}
	for _, id := range matches {
		index.EventIds = append(index.EventIds, id.String())
		entry, err := proto.Marshal(&linev1.CatalogEvent{EventId: id.String()})
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, catalogEventPrefix+id.String(), entry, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	value, err := proto.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Set(ctx, catalogIndexKey, value, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

func indexOf(ctx context.Context, t *testing.T, client *redis.Client) []uuid.UUID {
	t.Helper()
	value, err := client.Get(ctx, catalogIndexKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	index := &linev1.CatalogIndex{}
	if err := proto.Unmarshal(value, index); err != nil {
		t.Fatal(err)
	}
	ids := make([]uuid.UUID, 0, len(index.GetEventIds()))
	for _, id := range index.GetEventIds() {
		ids = append(ids, uuid.MustParse(id))
	}
	return ids
}

// catalogIs tells whether the catalog in Redis lists exactly the matches
// given, each with its markets in the order of match.markets, every market
// with its two selections and its status. A status list shorter than two
// means the markets after it are not in the catalog.
func catalogIs(ctx context.Context, t *testing.T, client *redis.Client, want map[match][2]linev1.MarketStatus) bool {
	t.Helper()
	index := indexOf(ctx, t, client)
	if len(index) != len(want) {
		return false
	}
	for m, statuses := range want {
		if !slices.Contains(index, m.event) {
			return false
		}
		value, err := client.Get(ctx, catalogEventPrefix+m.event.String()).Bytes()
		if err != nil {
			return false
		}
		entry := &linev1.CatalogEvent{}
		if err := proto.Unmarshal(value, entry); err != nil {
			t.Fatal(err)
		}
		listed := 0
		for i, status := range statuses {
			if status == linev1.MarketStatus_MARKET_STATUS_UNSPECIFIED {
				continue
			}
			listed++
			at := marketIndex(entry, m.markets[i])
			if at < 0 || entry.GetMarkets()[at].GetStatus() != status {
				return false
			}
			selections := entry.GetMarkets()[at].GetSelectionIds()
			if len(selections) != 2 || !slices.Contains(selections, m.selections[i][0].String()) || !slices.Contains(selections, m.selections[i][1].String()) {
				return false
			}
		}
		if len(entry.GetMarkets()) != listed {
			return false
		}
	}
	return true
}

// The reading back goes by the position of its reader: a transaction ends a
// partition with a control record, and the reading ends there too. Without
// the control records it would wait for a record that never comes, and the
// service would never read the feed.
func TestReadingBackEndsAtAControlRecord(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	m := newMatch()
	value, err := proto.Marshal(&linev1.LineUpdated{
		Envelope:    &commonv1.Envelope{EventId: uuid.Must(uuid.NewV7()).String(), EntityVersion: 1, OccurredAt: timestamppb.Now()},
		SelectionId: m.selections[0][0].String(), EventId: m.event.String(), MarketId: m.markets[0].String(),
		Odds: "1.90", MarketStatus: open, FeedVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.TransactionalID("line-test-"+uuid.Must(uuid.NewV7()).String()), kgo.DefaultProduceTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Key: []byte(m.selections[0][0].String()), Value: value,
		Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineUpdatedType)}}}
	if err := writer.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := writer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	// The coordinator of the transaction writes the marker of the commit a
	// moment after the commit has returned.
	standtest.Eventually(t, waitTimeout, "the marker of the commit at the end of the partition", func() bool { return recordsOf(ctx, t, topic) == 2 })

	line := newTestLine()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := restore(readCtx, theStand.KafkaBrokers(t), topic, line, time.Now, logger, watchdog); err != nil {
		t.Fatalf("restore = %v, want the reading to end at the control record", err)
	}
	if got := line.Selections(); got != 1 {
		t.Errorf("the line read back holds %d selections, want 1", got)
	}
}
