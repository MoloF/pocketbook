package line

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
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

// The descriptions against Kafka and Redis: from feed.events to the
// catalog, after a restart, and the names of the history with their time to
// live (DEC-100165, DEC-100174).

// describedIn returns the entry of the match in the catalog when it carries
// the score given, both markets with their kinds and every selection with
// its kind; nil otherwise.
func describedIn(ctx context.Context, t *testing.T, client *redis.Client, m match, home int32) *linev1.CatalogEvent {
	t.Helper()
	value, err := client.Get(ctx, catalogEventPrefix+m.event.String()).Bytes()
	if err != nil {
		return nil
	}
	entry := &linev1.CatalogEvent{}
	if err := proto.Unmarshal(value, entry); err != nil {
		t.Fatal(err)
	}
	if entry.GetSport() != "football" || entry.GetHomeScore() != home || len(entry.GetMarkets()) != 2 {
		return nil
	}
	for _, market := range entry.GetMarkets() {
		if market.GetKind() == "" || len(market.GetSelections()) != 2 {
			return nil
		}
		for _, s := range market.GetSelections() {
			if s.GetKind() == "" {
				return nil
			}
		}
	}
	return entry
}

// namesOf returns the names of the match and of its four selections as
// Redis has them, with the time to live of each; a name that is missing has
// none.
func namesOf(ctx context.Context, t *testing.T, client *redis.Client, m match) map[string]time.Duration {
	t.Helper()
	keys := []string{catalogEventNamePrefix + m.event.String()}
	for i := range 2 {
		for j := range 2 {
			keys = append(keys, catalogSelectionPrefix+m.selections[i][j].String())
		}
	}
	found := map[string]time.Duration{}
	for _, key := range keys {
		ttl, err := client.PTTL(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		// go-redis gives the -2 of a missing key as it is, and the -1 of a
		// key without a time to live the same way.
		if ttl != -2 {
			found[key] = ttl
		}
	}
	return found
}

// AC-100007: a description of the feed reaches the catalog, whatever the
// order of feed.odds and feed.events, and so does the next one. Every name
// of the history is written with its time to live. A restarted
// line-service, which has committed what it read of feed.events, has the
// description again from the reading back of the topic, before any new
// message of the feed, and writes the names again. A match whose markets
// are over leaves the catalog with its description, and its names stay.
func TestDescriptionsReachTheCatalogAndAreReadBack(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	// A time to live no other duration of the configuration has: a name
	// written with any other one is told apart.
	cfg.NamesTTL = 3*time.Hour + 7*time.Minute
	admin := redisAs(t, "admin")

	m := newMatch()
	now := time.Now()
	first := startService(t, cfg)
	publish(ctx, t, made.events, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now))
	var odds []*feedv1.OddsReceived
	for i := range 2 {
		for j := range 2 {
			odds = append(odds, m.odds(i, j, "2.00", 1, now))
		}
	}
	publish(ctx, t, made.odds, oddsOf(odds...)...)
	publish(ctx, t, made.events, m.description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now))
	standtest.Eventually(t, waitTimeout, "the second description in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	standtest.Eventually(t, waitTimeout, "the five names of the history", func() bool { return len(namesOf(ctx, t, admin, m)) == 5 })
	for key, ttl := range namesOf(ctx, t, admin, m) {
		if ttl <= cfg.NamesTTL-time.Minute || ttl > cfg.NamesTTL {
			t.Errorf("%s lives %s, want the time to live LINE_NAMES_TTL, %s", key, ttl, cfg.NamesTTL)
		}
	}
	first.stop(t)

	// The group has committed all it read of feed.events: what comes back
	// after the restart comes from the reading back of the topic.
	if committed, written := committedOf(ctx, t, made.group, made.events), recordsOf(ctx, t, made.events); committed != written {
		t.Fatalf("the group committed %d of the %d records of feed.events at its stop", committed, written)
	}
	theStand.FlushRedis(ctx, t)
	second := startService(t, cfg)
	standtest.Eventually(t, waitTimeout, "the description read back in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	standtest.Eventually(t, waitTimeout, "the names written again", func() bool { return len(namesOf(ctx, t, admin, m)) == 5 })
	for key, ttl := range namesOf(ctx, t, admin, m) {
		if ttl <= cfg.NamesTTL-time.Minute || ttl > cfg.NamesTTL {
			t.Errorf("after the restart %s lives %s, want the time to live LINE_NAMES_TTL, %s", key, ttl, cfg.NamesTTL)
		}
	}
	if got, _ := second.metric(t, "line_selections"); got != 4 {
		t.Errorf("line_selections = %v after the restart, want the 4 selections read back", got)
	}

	publish(ctx, t, made.results, m.result(0), m.result(1))
	standtest.Eventually(t, waitTimeout, "the match out of the catalog", func() bool {
		exists, err := admin.Exists(ctx, catalogEventPrefix+m.event.String()).Result()
		return err == nil && exists == 0 && len(indexOf(ctx, t, admin)) == 0
	})
	if names := namesOf(ctx, t, admin, m); len(names) != 5 {
		t.Errorf("the match left the line with %d of its 5 names, want all of them until their time to live", len(names))
	}
}

// The reading back takes line.odds first and feed.events after it, so the
// description of a match the line read back is kept, however long ago the
// feed wrote it and whatever tombstone follows it in the topic, until the
// match leaves the line with it (ADR-100015). Read the other way round, the
// line would not have the matches yet: the old description would be skipped
// as one of a match long gone, and the tombstone would forget the other.
func TestDescriptionsAreReadBackAfterTheLine(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	admin := redisAs(t, "admin")

	// One match described longer ago than LINE_FORGET_AFTER, and one the
	// feed is done with: a tombstone follows its description.
	old, done := newMatch(), newMatch()
	now := time.Now()
	first := startService(t, cfg)
	var odds []*feedv1.OddsReceived
	for _, m := range []match{old, done} {
		for i := range 2 {
			for j := range 2 {
				odds = append(odds, m.odds(i, j, "2.00", 1, now))
			}
		}
	}
	publish(ctx, t, made.odds, oddsOf(odds...)...)
	// Both matches in the line first: the old description of a match the
	// line does not have yet is one the next pass forgets.
	standtest.Eventually(t, waitTimeout, "both matches in the index of the catalog", func() bool {
		index := indexOf(ctx, t, admin)
		return slices.Contains(index, old.event) && slices.Contains(index, done.event)
	})
	publish(ctx, t, made.events,
		old.description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now.Add(-cfg.ForgetAfter-time.Hour)),
		done.description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now))
	publishTombstone(ctx, t, made.events, done.event)
	for name, m := range map[string]match{"old": old, "done": done} {
		standtest.Eventually(t, waitTimeout, "the description of the match "+name+" in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	}
	first.stop(t)

	if committed, written := committedOf(ctx, t, made.group, made.events), recordsOf(ctx, t, made.events); committed != written {
		t.Fatalf("the group committed %d of the %d records of feed.events at its stop", committed, written)
	}
	theStand.FlushRedis(ctx, t)
	startService(t, cfg)
	for name, m := range map[string]match{"old": old, "done": done} {
		standtest.Eventually(t, waitTimeout, "the description of the match "+name+" read back", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	}
}

// MEC-LINE, «Старт»: the reading back goes to the ends Kafka names when it
// begins, however many fetches that takes. A record larger than a fetch
// comes alone, and the record after it, in the next fetch, is read too. The
// reading of line.odds and that of feed.events are this one.
func TestTheReadingBackGoesToTheEndOverSeveralFetches(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	// Random bytes, which the compression of the producer cannot bring
	// under one fetch of the reader, a quarter of a MiB; each record in a
	// send of its own, a batch of its own.
	const fetchMaxBytes = 256 << 10
	big := make([]byte, fetchMaxBytes+fetchMaxBytes/2)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	for i, payload := range [][]byte{big, []byte("the last one")} {
		message := kafkax.Message{Topic: topic, Key: fmt.Sprint("record-", i), EventType: lineUpdatedType, Payload: payload}
		if _, err := producer.Send(ctx, []kafkax.Message{message}); err != nil {
			t.Fatal(err)
		}
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	var offsets []int64
	if err := readBack(ctx, theStand.KafkaBrokers(t), topic, time.Now, logger, watchdog, func(record *kgo.Record, _ time.Time) {
		offsets = append(offsets, record.Offset)
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(offsets, []int64{0, 1}) {
		t.Errorf("the reading back applied the records at the offsets %v, want both, 0 and 1", offsets)
	}
}

// publishTombstone writes a tombstone of the description of the match, as
// feed-simulator does once the match is over.
func publishTombstone(ctx context.Context, t *testing.T, topic string, event uuid.UUID) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if _, err := producer.Send(ctx, []kafkax.Message{{Topic: topic, Key: event.String(), EventType: eventDescribedType}}); err != nil {
		t.Fatal(err)
	}
}

// commandsSeen records what a client of Redis sends: the commands sent one
// by one, and those of every pipeline, MULTI and EXEC of a transaction
// included.
type commandsSeen struct {
	mu        sync.Mutex
	alone     [][]any
	pipelines [][][]any
}

func (h *commandsSeen) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *commandsSeen) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.mu.Lock()
		h.alone = append(h.alone, cmd.Args())
		h.mu.Unlock()
		return next(ctx, cmd)
	}
}

func (h *commandsSeen) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		pipeline := make([][]any, 0, len(cmds))
		for _, cmd := range cmds {
			pipeline = append(pipeline, cmd.Args())
		}
		h.mu.Lock()
		h.pipelines = append(h.pipelines, pipeline)
		h.mu.Unlock()
		return next(ctx, cmds)
	}
}

// take returns what was seen so far and forgets it.
func (h *commandsSeen) take() (alone [][]any, pipelines [][][]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	alone, pipelines = h.alone, h.pipelines
	h.alone, h.pipelines = nil, nil
	return alone, pipelines
}

// namesSet returns the keys of the names a list of commands sets, each with
// the time to live it is set with, and how many times each is set.
func namesSet(t *testing.T, commands [][]any) (map[string]time.Duration, map[string]int) {
	t.Helper()
	ttls, times := map[string]time.Duration{}, map[string]int{}
	for _, args := range commands {
		if len(args) < 2 || !strings.EqualFold(fmt.Sprint(args[0]), "set") {
			continue
		}
		key := fmt.Sprint(args[1])
		if !strings.HasPrefix(key, catalogEventNamePrefix) && !strings.HasPrefix(key, catalogSelectionPrefix) {
			continue
		}
		times[key]++
		ttls[key] = 0
		for i := 3; i+1 < len(args); i++ {
			n, err := strconv.ParseInt(fmt.Sprint(args[i+1]), 10, 64)
			switch {
			case err != nil:
			case strings.EqualFold(fmt.Sprint(args[i]), "ex"):
				ttls[key] = time.Duration(n) * time.Second
			case strings.EqualFold(fmt.Sprint(args[i]), "px"):
				ttls[key] = time.Duration(n) * time.Millisecond
			}
		}
	}
	return ttls, times
}

// DEC-100174: a sync writes the names in its one MULTI, beside the entries
// and the index, every name once and with LINE_NAMES_TTL; a sync with
// nothing new names nothing, and a whole sync names every match and
// selection of the line again, in its MULTI too.
func TestTheNamesAreWrittenInTheTransactionOfTheCatalog(t *testing.T) {
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, topics{})
	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	seen := &commandsSeen{}
	client.AddHook(seen)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	l := newTestLine()
	m := newMatch()
	openMatch(t, l, m, start)
	describe(t, l, m.description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, start), start)
	const ttl = 3*time.Hour + 7*time.Minute
	c := newCatalog(l, client, time.Second, ttl, cfg.RedisTimeout, logger, watchdog)

	for _, tt := range []struct {
		name  string
		whole bool
		// wantNames is how many names the sync writes.
		wantNames int
	}{
		{name: "the first sync after the description", wantNames: 5},
		{name: "a sync with nothing new", wantNames: 0},
		{name: "a whole sync", whole: true, wantNames: 5},
	} {
		if err := c.sync(ctx, tt.whole); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		alone, pipelines := seen.take()
		if ttls, _ := namesSet(t, alone); len(ttls) != 0 {
			t.Errorf("%s: the names %v are set outside a transaction", tt.name, ttls)
		}
		named := 0
		for _, pipeline := range pipelines {
			ttls, times := namesSet(t, pipeline)
			if len(ttls) == 0 {
				continue
			}
			named += len(ttls)
			first, last := fmt.Sprint(pipeline[0][0]), fmt.Sprint(pipeline[len(pipeline)-1][0])
			index := false
			for _, args := range pipeline {
				index = index || (strings.EqualFold(fmt.Sprint(args[0]), "set") && fmt.Sprint(args[1]) == catalogIndexKey)
			}
			if !strings.EqualFold(first, "multi") || !strings.EqualFold(last, "exec") || !index {
				t.Errorf("%s: the names are set in a pipeline from %s to %s, with the index: %t; want the MULTI of the catalog", tt.name, first, last, index)
			}
			for key, n := range times {
				if n != 1 || ttls[key] != ttl {
					t.Errorf("%s: %s is set %d times with the time to live %s, want once with %s", tt.name, key, n, ttls[key], ttl)
				}
			}
		}
		if named != tt.wantNames {
			t.Errorf("%s: %d names are set, want %d", tt.name, named, tt.wantNames)
		}
	}
}

// A description the line cannot keep goes to feed.events.dlq and the next
// one is applied: one of version 0, and a value of no bytes, which is no
// tombstone. A tombstone of the feed is no error and goes nowhere, and a
// repeat of a description is counted stale. All of them have the key of the
// match, so they come in one partition, in the order they were written.
func TestDescriptionsTheLineCannotTakeGoToTheDeadLetterTopic(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	service := startService(t, testConfig(t, made))
	admin := redisAs(t, "admin")

	m := newMatch()
	now := time.Now()
	described := func(d *feedv1.EventDescribed) kafkax.Message {
		t.Helper()
		payload, err := proto.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		return kafkax.Message{Topic: made.events, Key: m.event.String(), EventType: eventDescribedType, Payload: payload}
	}
	good := m.description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now)
	messages := []kafkax.Message{
		described(m.description(0, commonv1.EventState_EVENT_STATE_LIVE, 3, 0, now)),
		{Topic: made.events, Key: m.event.String(), EventType: eventDescribedType, Payload: []byte{}},
		{Topic: made.events, Key: m.event.String(), EventType: eventDescribedType},
		described(good),
		described(good),
	}
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if _, err := producer.Send(ctx, messages); err != nil {
		t.Fatal(err)
	}
	var odds []*feedv1.OddsReceived
	for i := range 2 {
		for j := range 2 {
			odds = append(odds, m.odds(i, j, "2.00", 1, now))
		}
	}
	publish(ctx, t, made.odds, oddsOf(odds...)...)

	standtest.Eventually(t, waitTimeout, "the description after the bad ones in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	// The repeat is the last message of the key: once it is counted, every
	// message before it is handled.
	standtest.Eventually(t, waitTimeout, "the repeat counted stale", func() bool {
		stale, _ := service.metric(t, "line_stale_descriptions_total")
		return stale == 1
	})
	if got := recordsOf(ctx, t, made.events+kafkax.DLQSuffix); got != 2 {
		t.Errorf("feed.events.dlq holds %d records, want the description of version 0 and the value of no bytes, and not the tombstone", got)
	}
}

// The names of the stand fit its Redis (DEC-100174): the matches the feed
// of .env.example brings in LINE_NAMES_TTL of .env.example, each with its
// markets and selections, named as the catalog of the service names them,
// take no more than half of the maxmemory of redis.conf; the other half is
// the catalog's, the counters' of BFF and the server's own. What a match
// costs is measured here, on the Redis of the image of the stand: the
// used_memory a thousand of them add.
func TestTheNamesOfTheStandFitItsRedis(t *testing.T) {
	ctx := context.Background()
	theStand.FlushRedis(ctx, t)
	env := readEnvFile(t, filepath.Join(repoRoot, ".env.example"))
	number := func(name string) int {
		t.Helper()
		n, err := strconv.Atoi(env[name])
		if err != nil || n < 1 {
			t.Fatalf("%s of .env.example is %q", name, env[name])
		}
		return n
	}
	duration := func(name string) time.Duration {
		t.Helper()
		d, err := time.ParseDuration(env[name])
		if err != nil || d <= 0 {
			t.Fatalf("%s of .env.example is %q", name, env[name])
		}
		return d
	}
	events, markets, selections := number("FEED_EVENTS"), number("FEED_MARKETS"), number("FEED_SELECTIONS")
	lifetime, ttl := duration("FEED_EVENT_LIFETIME"), duration("LINE_NAMES_TTL")
	maxmemory := maxmemoryOf(t, filepath.Join(repoRoot, "deploy/compose/redis/redis.conf"))

	// Names as long as the longest of the data file of feed-simulator, and
	// kinds as long as its longest.
	const sample = 1000
	toName := names{events: map[uuid.UUID]*linev1.CatalogEventName{}, selections: map[uuid.UUID]*linev1.CatalogSelectionName{}}
	for range sample {
		event := uuid.Must(uuid.NewV7())
		toName.events[event] = &linev1.CatalogEventName{
			Sport: "ice_hockey", League: "Ostrand Premier Division", HomeTeam: "Glimmerfjord Ptarmigans", AwayTeam: "Dravik Snow Leopards",
			StartsAt: timestamppb.Now(),
		}
		for range markets * selections {
			toName.selections[uuid.Must(uuid.NewV7())] = &linev1.CatalogSelectionName{
				EventId: event.String(), MarketKind: "match_result", MarketParameter: "-1.5", SelectionKind: "under", SelectionParameter: "+1.5",
			}
		}
	}
	cfg := testConfig(t, topics{})
	client := newRedisClient(cfg)
	t.Cleanup(func() { _ = client.Close() })
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	c := newCatalog(newTestLine(), client, time.Second, ttl, cfg.RedisTimeout, logger, watchdog)
	admin := redisAs(t, "admin")
	before := usedMemory(ctx, t, admin)
	if err := c.write(ctx, nil, &linev1.CatalogIndex{}, toName, false); err != nil {
		t.Fatal(err)
	}
	perMatch := float64(usedMemory(ctx, t, admin)-before) / sample

	matchesAtTheTTL := float64(events) * ttl.Seconds() / lifetime.Seconds()
	atTheTTL := matchesAtTheTTL * perMatch
	t.Logf("a match with its %d names costs %.0f B of Redis, %.0f B a name; the feed of .env.example names %.0f matches in %s: %.1f MiB of the %d MiB of the stand",
		1+markets*selections, perMatch, perMatch/float64(1+markets*selections), matchesAtTheTTL, ttl, atTheTTL/(1<<20), maxmemory>>20)
	if atTheTTL > float64(maxmemory)/2 {
		t.Errorf("the names of the stand take %.1f MiB at LINE_NAMES_TTL %s, more than half of the maxmemory of %d MiB", atTheTTL/(1<<20), ttl, maxmemory>>20)
	}
}

// readEnvFile reads the variables of an env file.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if key, value, found := strings.Cut(line, "="); found && !strings.HasPrefix(line, "#") {
			env[key] = value
		}
	}
	return env
}

// maxmemoryOf reads maxmemory out of a redis.conf, written in mb.
func maxmemoryOf(t *testing.T, path string) int64 {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && fields[0] == "maxmemory" {
			mb, err := strconv.ParseInt(strings.TrimSuffix(fields[1], "mb"), 10, 64)
			if err != nil || !strings.HasSuffix(fields[1], "mb") {
				t.Fatalf("maxmemory of %s is %q, want a number of mb", path, fields[1])
			}
			return mb << 20
		}
	}
	t.Fatalf("%s sets no maxmemory", path)
	return 0
}

// usedMemory is used_memory of INFO memory: what maxmemory is judged by.
func usedMemory(ctx context.Context, t *testing.T, admin *redis.Client) int64 {
	t.Helper()
	info, err := admin.Info(ctx, "memory").Result()
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(info) {
		if value, found := strings.CutPrefix(strings.TrimSpace(line), "used_memory:"); found {
			bytes, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return bytes
		}
	}
	t.Fatalf("INFO memory says no used_memory: %s", info)
	return 0
}
