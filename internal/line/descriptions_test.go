package line

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/line/linetest"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The descriptions against Kafka and Redis: from feed.events to the
// catalog, after a restart, and the names of the history with their time to
// live.

// eventDescribedType is the event-type of every message of feed.events.
var eventDescribedType = string((&feedv1.EventDescribed{}).ProtoReflect().Descriptor().FullName())

// describedIn returns the entry of the match in the catalog when it carries
// the score given, both markets with their kinds and every selection with
// its kind; nil otherwise.
func describedIn(ctx context.Context, t *testing.T, client *redis.Client, m linetest.Match, home int32) *linev1.CatalogEvent {
	t.Helper()
	entry := entryOf(ctx, t, client, m)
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

// namesOf returns the names of the match and its four selections as Redis
// has them, each with its time to live; a missing name has none.
func namesOf(ctx context.Context, t *testing.T, client *redis.Client, m linetest.Match) map[string]time.Duration {
	t.Helper()
	keys := []string{eventNameKeyPrefix + m.Event.String()}
	for i := range 2 {
		for j := range 2 {
			keys = append(keys, selectionKeyPrefix+m.Selections[i][j].String())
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

// checkNamesTTL checks that every name of the match lives LINE_NAMES_TTL;
// phase names the moment in a failure.
func checkNamesTTL(ctx context.Context, t *testing.T, client *redis.Client, m linetest.Match, ttl time.Duration, phase string) {
	t.Helper()
	for key, left := range namesOf(ctx, t, client, m) {
		if left <= ttl-time.Minute || left > ttl {
			t.Errorf("%s: %s lives %s, want the time to live LINE_NAMES_TTL, %s", phase, key, left, ttl)
		}
	}
}

// A description of the feed reaches the catalog, whatever the order of
// feed.odds and feed.events, and so does the next one. Every name of the
// history is written with its time to live. A restarted line-service, which
// has committed what it read of feed.events, has the description again
// from reading the topic back, before any new message of the feed, and
// writes the names again. A match whose markets are over leaves the
// catalog with its description, and its names stay.
func TestServe_descriptionsReadBack(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	// A time to live no other duration of the configuration has: a name
	// written with any other one is told apart.
	cfg.NamesTTL = 3*time.Hour + 7*time.Minute
	admin := redisAs(t, "admin")

	m := linetest.NewMatch()
	now := time.Now()
	first := startService(t, cfg)
	publish(ctx, t, made.events, m.Description(1, commonv1.EventState_EVENT_STATE_PREMATCH, 0, 0, now))
	publish(ctx, t, made.odds, openOdds(m, now)...)
	publish(ctx, t, made.events, m.Description(2, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now))
	standtest.Eventually(t, waitTimeout, "the second description in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	standtest.Eventually(t, waitTimeout, "the five names of the history", func() bool { return len(namesOf(ctx, t, admin, m)) == 5 })
	checkNamesTTL(ctx, t, admin, m, cfg.NamesTTL, "before the restart")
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
	checkNamesTTL(ctx, t, admin, m, cfg.NamesTTL, "after the restart")
	if got, _ := second.metric(t, "line_selections"); got != 4 {
		t.Errorf("line_selections = %v after the restart, want the 4 selections read back", got)
	}

	publish(ctx, t, made.results, m.Result(0), m.Result(1))
	standtest.Eventually(t, waitTimeout, "the match out of the catalog", func() bool {
		exists, err := admin.Exists(ctx, eventKeyPrefix+m.Event.String()).Result()
		return err == nil && exists == 0 && len(indexOf(ctx, t, admin)) == 0
	})
	if names := namesOf(ctx, t, admin, m); len(names) != 5 {
		t.Errorf("the match left the line with %d of its 5 names, want all of them until their time to live", len(names))
	}
}

// The reading back takes line.odds first and feed.events after it, so the
// description of a match the line read back is kept, however long ago the
// feed wrote it and whatever tombstone follows it in the topic, until the
// match leaves the line with it. Read the other way round, the line would
// not have the matches yet: the old description would be skipped as one of
// a match long gone, and the tombstone would forget the other.
func TestServe_descriptionsAfterLine(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	cfg := testConfig(t, made)
	admin := redisAs(t, "admin")

	// One match described longer ago than LINE_FORGET_AFTER, and one the
	// feed is done with: a tombstone follows its description.
	old, done := linetest.NewMatch(), linetest.NewMatch()
	now := time.Now()
	first := startService(t, cfg)
	publish(ctx, t, made.odds, append(openOdds(old, now), openOdds(done, now)...)...)
	// Both matches in the line first: the old description of a match the
	// line does not have yet is one the next pass forgets.
	standtest.Eventually(t, waitTimeout, "both matches in the index of the catalog", func() bool {
		index := indexOf(ctx, t, admin)
		return slices.Contains(index, old.Event) && slices.Contains(index, done.Event)
	})
	publish(ctx, t, made.events,
		old.Description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now.Add(-cfg.ForgetAfter-time.Hour)),
		done.Description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now))
	publishTombstone(ctx, t, made.events, done.Event)
	for name, m := range map[string]linetest.Match{"old": old, "done": done} {
		standtest.Eventually(t, waitTimeout, "the description of the match "+name+" in the catalog", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	}
	first.stop(t)

	if committed, written := committedOf(ctx, t, made.group, made.events), recordsOf(ctx, t, made.events); committed != written {
		t.Fatalf("the group committed %d of the %d records of feed.events at its stop", committed, written)
	}
	theStand.FlushRedis(ctx, t)
	startService(t, cfg)
	for name, m := range map[string]linetest.Match{"old": old, "done": done} {
		standtest.Eventually(t, waitTimeout, "the description of the match "+name+" read back", func() bool { return describedIn(ctx, t, admin, m, 1) != nil })
	}
}

// publishTombstone writes a tombstone of the description of the match, as
// feed-simulator does once the match is over.
func publishTombstone(ctx context.Context, t *testing.T, topic string, event ids.MatchID) {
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

// A description the line cannot keep goes to feed.events.dlq and the next
// one is applied: one of version 0, and a value of no bytes, which is no
// tombstone. A tombstone of the feed is no error and goes nowhere, and a
// repeat of a description is counted stale. All of them have the key of the
// match, so they come in one partition, in the order they were written.
func TestServe_descriptionsToDeadLetter(t *testing.T) {
	ctx := testContext(t)
	made := newTopics(ctx, t)
	theStand.FlushRedis(ctx, t)
	service := startService(t, testConfig(t, made))
	admin := redisAs(t, "admin")

	m := linetest.NewMatch()
	now := time.Now()
	described := func(d *feedv1.EventDescribed) kafkax.Message {
		t.Helper()
		payload, err := proto.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		return kafkax.Message{Topic: made.events, Key: m.Event.String(), EventType: eventDescribedType, Payload: payload}
	}
	good := m.Description(1, commonv1.EventState_EVENT_STATE_LIVE, 1, 0, now)
	messages := []kafkax.Message{
		described(m.Description(0, commonv1.EventState_EVENT_STATE_LIVE, 3, 0, now)),
		{Topic: made.events, Key: m.Event.String(), EventType: eventDescribedType, Payload: []byte{}},
		{Topic: made.events, Key: m.Event.String(), EventType: eventDescribedType},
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
	publish(ctx, t, made.odds, openOdds(m, now)...)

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
