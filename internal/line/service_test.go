package line

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The service against Kafka and Redis: what it writes to line.odds, how it
// reads it back after a restart, and the catalog it keeps.

// The contract's statuses, which line.odds and the catalog carry.
const (
	open   = linev1.MarketStatus_MARKET_STATUS_OPEN
	closed = linev1.MarketStatus_MARKET_STATUS_CLOSED
)

func TestValidate(t *testing.T) {
	valid := Config{
		ShutdownTimeout:     10 * time.Second,
		KafkaBrokers:        []string{"localhost:9092"},
		Margin:              "0.05",
		SuspendAfter:        10 * time.Second,
		RemoveAfter:         30 * time.Second,
		ForgetAfter:         10 * time.Minute,
		CatalogSyncInterval: time.Second,
		NamesTTL:            30 * 24 * time.Hour,
		RedisAddr:           "localhost:6379",
		RedisUser:           "line",
		RedisPassword:       "line",
		RedisPoolSize:       4,
		RedisTimeout:        2 * time.Second,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("the defaults are refused: %v", err)
	}
	tests := []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"no time to stop", func(c *Config) { c.ShutdownTimeout = 0 }, "LINE_SHUTDOWN_TIMEOUT"},
		{"no brokers", func(c *Config) { c.KafkaBrokers = nil }, "LINE_KAFKA_BROKERS"},
		{"a Kafka user without a password", func(c *Config) { c.KafkaSASLUsername = "line" }, "LINE_KAFKA_SASL_USERNAME, LINE_KAFKA_SASL_PASSWORD"},
		{"a Kafka password without a user", func(c *Config) { c.KafkaSASLPassword = "secret" }, "LINE_KAFKA_SASL_USERNAME, LINE_KAFKA_SASL_PASSWORD"},
		{"a margin that is no number", func(c *Config) { c.Margin = "five" }, "LINE_MARGIN"},
		{"a margin below zero", func(c *Config) { c.Margin = "-0.05" }, "LINE_MARGIN"},
		{"a margin of 1", func(c *Config) { c.Margin = "1" }, "LINE_MARGIN"},
		{"a silence shorter than a pass", func(c *Config) { c.SuspendAfter = 500 * time.Millisecond }, "LINE_SUSPEND_AFTER"},
		{"a pause of 6 s, the time a repeat of the feed may take", func(c *Config) { c.RemoveAfter = 6 * time.Second }, "LINE_REMOVE_AFTER"},
		{"a pause shorter than that", func(c *Config) { c.RemoveAfter = time.Second }, "LINE_REMOVE_AFTER"},
		{"forgetting a silent match before its pause", func(c *Config) { c.ForgetAfter = 30 * time.Second }, "LINE_FORGET_AFTER"},
		{"forgetting a silent match before suspending it", func(c *Config) { c.SuspendAfter, c.ForgetAfter = time.Hour, 50*time.Minute }, "LINE_FORGET_AFTER"},
		{"no sync interval", func(c *Config) { c.CatalogSyncInterval = 0 }, "LINE_CATALOG_SYNC_INTERVAL"},
		{"names that live no time", func(c *Config) { c.NamesTTL = 0 }, "LINE_NAMES_TTL"},
		{"names that live less than a second", func(c *Config) { c.NamesTTL = 999 * time.Millisecond }, "LINE_NAMES_TTL"},
		{"no Redis", func(c *Config) { c.RedisAddr = "" }, "LINE_REDIS_ADDR"},
		{"no user of Redis", func(c *Config) { c.RedisUser = "" }, "LINE_REDIS_USER"},
		{"a pool of none", func(c *Config) { c.RedisPoolSize = 0 }, "LINE_REDIS_POOL_SIZE"},
		{"no time for Redis", func(c *Config) { c.RedisTimeout = 0 }, "LINE_REDIS_TIMEOUT"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.change(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Errorf("Validate = %v, want an error about %s", err, tt.want)
			}
		})
	}
	sevenSeconds := valid
	sevenSeconds.RemoveAfter = 7 * time.Second
	if err := sevenSeconds.Validate(); err != nil {
		t.Errorf("LINE_REMOVE_AFTER of 7 s is refused: %v", err)
	}
}

// lineStates reads the line's states out of line.odds' records; a tombstone
// is a nil state.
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

// line-service writes the line to line.odds and stops; a new one reads the
// same line back from the topic, without the selections of a forgotten
// market, and only then reads the feed. The feed sent again while the
// service was away writes nothing to line.odds when the new one reads it,
// and fresh odds of a selection get the line's next version. Were the feed
// read before the line, the repeats would meet an empty line and be written
// again.
func TestServe_lineReadBack(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)

	m := linetest.NewMatch()
	sent := time.Now()
	open0 := []*feedv1.OddsReceived{m.Odds(0, 0, "2.00", 1, sent), m.Odds(0, 1, "2.00", 1, sent), m.Odds(0, 0, "2.50", 2, sent)}
	closing := []*feedv1.OddsReceived{m.Odds(1, 0, "2.00", 1, sent), m.Odds(1, 1, "2.00", 1, sent)}

	first := startService(t, cfg)
	publish(ctx, t, made.odds, append(slices.Clone(open0), closing...)...)
	standtest.Eventually(t, waitTimeout, "the five states in line.odds", func() bool { return recordsOf(ctx, t, made.line) == 5 })
	publish(ctx, t, made.results, m.Result(1))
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
	again = append(again, m.Odds(0, 1, "3.00", 2, time.Now()))
	publish(ctx, t, made.odds, again...)

	second := startService(t, cfg)
	standtest.Eventually(t, waitTimeout, "the fresh odds in line.odds", func() bool { return recordsOf(ctx, t, made.line) >= 10 })
	// Time for a stray write of the repeats to land.
	time.Sleep(time.Second)
	if got := recordsOf(ctx, t, made.line); got != 10 {
		t.Fatalf("line.odds holds %d records, want 10: the feed sent again wrote %d", got, got-10)
	}
	checkCountersAfterRestart(t, second)
	checkLineOdds(ctx, t, made.line, m)
}

// checkCountersAfterRestart checks the restarted service: the open market's
// two selections, its three repeats counted stale and the forgotten
// market's two odds late; two counters, so that a service away for long
// shows as such.
func checkCountersAfterRestart(t *testing.T, service *running) {
	t.Helper()
	if got, _ := service.metric(t, "line_selections"); got != 2 {
		t.Errorf("line_selections = %v after the restart, want the 2 selections of the open market", got)
	}
	if got, _ := service.metric(t, "line_stale_updates_total"); got != 3 {
		t.Errorf("line_stale_updates_total = %v, want the 3 repeats of the open market", got)
	}
	if got, _ := service.metric(t, "line_late_updates_total"); got != 2 {
		t.Errorf("line_late_updates_total = %v, want the 2 late odds of the forgotten market", got)
	}
}

// checkLineOdds checks the ten records of line.odds: the fresh odds of the
// open market under the line's second version, and each selection of the
// closed market open, closed and gone.
func checkLineOdds(ctx context.Context, t *testing.T, topic string, m linetest.Match) {
	t.Helper()
	states := lineStates(t, theStand.ReadUntil(ctx, t, topic, func(records []*kgo.Record) bool { return len(records) >= 10 }))
	fresh := states[m.Selections[0][1].String()]
	last := fresh[len(fresh)-1]
	if last.GetEnvelope().GetEntityVersion() != 2 || last.GetFeedVersion() != 2 || last.GetOdds() != "2.85" || last.GetMarketStatus() != open {
		t.Errorf("the fresh odds were written as %v, want version 2 of the line, version 2 of the feed, 2.85, open", last)
	}
	for j := range 2 {
		forgotten := states[m.Selections[1][j].String()]
		if len(forgotten) != 3 || forgotten[1].GetMarketStatus() != closed || forgotten[2] != nil {
			t.Errorf("selection %d of the closed market has %v in line.odds, want open, closed and a tombstone", j, forgotten)
		}
	}
}

// openOdds are the odds that open the four selections of the match.
func openOdds(m linetest.Match, sent time.Time) []*feedv1.OddsReceived {
	var odds []*feedv1.OddsReceived
	for i := range 2 {
		for j := range 2 {
			odds = append(odds, m.Odds(i, j, "2.00", 1, sent))
		}
	}
	return odds
}

// The catalog in Redis names exactly the matches of the line with the
// status of every market; a result closes a market in it, and a match
// whose markets are forgotten leaves it. A restart writes the whole catalog
// again and takes out what the line does not have. The ACL user of
// line-service may do nothing but that.
func TestServe_catalogInRedis(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	admin := redisAs(t, "admin")

	leftOver := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}
	putInCatalog(ctx, t, admin, leftOver)

	service := startService(t, cfg)
	a, b := linetest.NewMatch(), linetest.NewMatch()
	now := time.Now()
	for _, m := range []linetest.Match{a, b} {
		publish(ctx, t, made.odds, openOdds(m, now)...)
	}
	standtest.Eventually(t, waitTimeout, "both matches open in the catalog, and nothing else", func() bool {
		return catalogIs(ctx, t, admin, map[linetest.Match][2]linev1.MarketStatus{a: {open, open}, b: {open, open}})
	})
	if exists, err := admin.Exists(ctx, eventKeyPrefix+leftOver.String()).Result(); err != nil || exists != 0 {
		t.Errorf("the entry of a match an earlier run left is still there: %d, %v", exists, err)
	}

	publish(ctx, t, made.results, a.Result(1))
	standtest.Eventually(t, waitTimeout, "the market with its result closed in the catalog", func() bool {
		return catalogIs(ctx, t, admin, map[linetest.Match][2]linev1.MarketStatus{a: {open, closed}, b: {open, open}})
	})
	publish(ctx, t, made.results, b.Result(0), b.Result(1))
	standtest.Eventually(t, waitTimeout, "the match whose markets were forgotten out of the catalog", func() bool {
		return catalogIs(ctx, t, admin, map[linetest.Match][2]linev1.MarketStatus{a: {open}})
	})
	service.stop(t)

	// Somebody else's match in the index while the service is away.
	stranger := ids.MatchID{UUID: uuid.Must(uuid.NewV7())}
	putInCatalog(ctx, t, admin, append(indexOf(ctx, t, admin), stranger)...)
	startService(t, cfg)
	standtest.Eventually(t, waitTimeout, "the index written anew without the stranger", func() bool {
		return !slices.Contains(indexOf(ctx, t, admin), stranger)
	})
	if exists, _ := admin.Exists(ctx, eventKeyPrefix+stranger.String()).Result(); exists != 0 {
		t.Error("the entry of the stranger is still there after the restart")
	}
	checkLineUserACL(ctx, t)
}

// checkLineUserACL checks that line-service's user may touch the keys of
// the catalog and nothing else.
func checkLineUserACL(ctx context.Context, t *testing.T) {
	t.Helper()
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
func TestServe_oddsToDeadLetter(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	startService(t, testConfig(t, made))

	m := linetest.NewMatch()
	now := time.Now()
	publish(ctx, t, made.odds, m.Odds(0, 0, "1.00", 1, now), m.Odds(0, 0, "evens", 1, now), m.Odds(0, 1, "2.00", 1, now))
	standtest.Eventually(t, waitTimeout, "the valid odds in line.odds", func() bool { return recordsOf(ctx, t, made.line) == 1 })
	standtest.Eventually(t, waitTimeout, "two messages in the dead-letter topic", func() bool { return recordsOf(ctx, t, made.odds+kafkax.DLQSuffix) == 2 })
}

// putInCatalog writes an index of the given matches and an entry of each, as
// an earlier run or somebody else could have left them.
func putInCatalog(ctx context.Context, t *testing.T, admin *redis.Client, matches ...ids.MatchID) {
	t.Helper()
	index := &linev1.CatalogIndex{}
	for _, id := range matches {
		index.EventIds = append(index.EventIds, id.String())
		entry, err := proto.Marshal(&linev1.CatalogEvent{EventId: id.String()})
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.Set(ctx, eventKeyPrefix+id.String(), entry, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	value, err := proto.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Set(ctx, indexKey, value, 0).Err(); err != nil {
		t.Fatal(err)
	}
}

func indexOf(ctx context.Context, t *testing.T, client *redis.Client) []ids.MatchID {
	t.Helper()
	value, err := client.Get(ctx, indexKey).Bytes()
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
	matches := make([]ids.MatchID, 0, len(index.GetEventIds()))
	for _, id := range index.GetEventIds() {
		matches = append(matches, ids.MatchID{UUID: uuid.MustParse(id)})
	}
	return matches
}

// entryOf reads the match's entry in the catalog; nil when it has none.
func entryOf(ctx context.Context, t *testing.T, client *redis.Client, m linetest.Match) *linev1.CatalogEvent {
	t.Helper()
	value, err := client.Get(ctx, eventKeyPrefix+m.Event.String()).Bytes()
	if err != nil {
		return nil
	}
	entry := &linev1.CatalogEvent{}
	if err := proto.Unmarshal(value, entry); err != nil {
		t.Fatal(err)
	}
	return entry
}

// catalogIs tells whether the catalog in Redis lists exactly the matches
// given, each with its markets in the order of Match.Markets, every market
// with its two selections and its status. A status list shorter than two
// means the markets after it are not in the catalog.
func catalogIs(ctx context.Context, t *testing.T, client *redis.Client, want map[linetest.Match][2]linev1.MarketStatus) bool {
	t.Helper()
	index := indexOf(ctx, t, client)
	if len(index) != len(want) {
		return false
	}
	for m, statuses := range want {
		if !slices.Contains(index, m.Event) {
			return false
		}
		if entry := entryOf(ctx, t, client, m); entry == nil || !entryHas(entry, m, statuses) {
			return false
		}
	}
	return true
}

// entryHas tells whether the entry lists the match's markets with the
// statuses given, and no other, each with its two selections.
func entryHas(entry *linev1.CatalogEvent, m linetest.Match, statuses [2]linev1.MarketStatus) bool {
	listed := 0
	for i, status := range statuses {
		if status == linev1.MarketStatus_MARKET_STATUS_UNSPECIFIED {
			continue
		}
		listed++
		at := marketIndex(entry, m.Markets[i])
		if at < 0 || entry.GetMarkets()[at].GetStatus() != status {
			return false
		}
		selections := entry.GetMarkets()[at].GetSelectionIds()
		if len(selections) != 2 || !slices.Contains(selections, m.Selections[i][0].String()) || !slices.Contains(selections, m.Selections[i][1].String()) {
			return false
		}
	}
	return len(entry.GetMarkets()) == listed
}

func marketIndex(entry *linev1.CatalogEvent, market ids.MarketID) int {
	for i, m := range entry.GetMarkets() {
		if m.GetMarketId() == market.String() {
			return i
		}
	}
	return -1
}
