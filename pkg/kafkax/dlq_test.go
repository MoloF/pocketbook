package kafkax

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// deadLetterRecord is a dead-letter message as the consumer writes it: the
// message as it came, with the headers it got on the way in.
func deadLetterRecord(t *testing.T, topic string, partition int32, i item, reason, group string, from int64) *kgo.Record {
	t.Helper()
	record := eventRecord(t, topic+DLQSuffix, partition, i)
	record.Headers = append(record.Headers,
		kgo.RecordHeader{Key: HeaderTraceParent, Value: []byte(sentTrace)},
		kgo.RecordHeader{Key: HeaderDLQReason, Value: []byte(reason)},
		kgo.RecordHeader{Key: HeaderDLQGroup, Value: []byte(group)},
		kgo.RecordHeader{Key: HeaderDLQPartition, Value: []byte("0")},
		kgo.RecordHeader{Key: HeaderDLQOffset, Value: []byte(strconv.FormatInt(from, 10))},
	)
	return record
}

// dlqTopics creates a test topic and its dead-letter topic, two partitions
// each, and writes the dead letters.
func dlqTopics(ctx context.Context, t *testing.T, settings map[string]string, letters ...*kgo.Record) string {
	t.Helper()
	topic := theStand.NewTopicWith(ctx, t, 2, settings)
	theStand.CreateTopic(ctx, t, topic+DLQSuffix, 2)
	for _, letter := range letters {
		letter.Topic = topic + DLQSuffix
	}
	if len(letters) > 0 {
		newWriter(t).write(ctx, t, letters...)
	}
	return topic
}

// A dead-letter topic's list: every message, partition after partition, with
// its place and headers and without its body.
func TestListDeadLetters(t *testing.T) {
	ctx := testContext(t)
	letters := []*kgo.Record{
		deadLetterRecord(t, "", 1, item{"player-2", 1}, "no bet", "wallet-settlement", 1),
		deadLetterRecord(t, "", 0, item{"player-1", 1}, "stake is negative", "wallet-settlement", 2),
		deadLetterRecord(t, "", 0, item{"player-1", 2}, "stake is negative", "wallet-settlement", 3),
	}
	topic := dlqTopics(ctx, t, nil, letters...)

	got, err := ListDeadLetters(ctx, theStand.KafkaBrokers(t), SASL{}, topic+DLQSuffix)
	if err != nil {
		t.Fatal(err)
	}
	want := []DeadLetter{
		{Partition: 0, Offset: 0, Key: "player-1", EventType: stringEvent, Reason: "stake is negative", Group: "wallet-settlement", SourcePartition: "0", SourceOffset: "2"},
		{Partition: 0, Offset: 1, Key: "player-1", EventType: stringEvent, Reason: "stake is negative", Group: "wallet-settlement", SourcePartition: "0", SourceOffset: "3"},
		{Partition: 1, Offset: 0, Key: "player-2", EventType: stringEvent, Reason: "no bet", Group: "wallet-settlement", SourcePartition: "0", SourceOffset: "1"},
	}
	if len(got) != len(want) {
		t.Fatalf("listed %d messages, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		got[i].record = nil
		if got[i] != want[i] {
			t.Errorf("message %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	t.Run("an empty dead-letter topic lists nothing", func(t *testing.T) {
		empty := dlqTopics(ctx, t, nil)
		got, err := ListDeadLetters(ctx, theStand.KafkaBrokers(t), SASL{}, empty+DLQSuffix)
		if err != nil || len(got) != 0 {
			t.Errorf("ListDeadLetters = %v, %v; want nothing and no error", got, err)
		}
	})
	t.Run("a topic that is no dead-letter topic is refused", func(t *testing.T) {
		if _, err := ListDeadLetters(ctx, theStand.KafkaBrokers(t), SASL{}, topic); err == nil {
			t.Error("ListDeadLetters read a topic whose name does not end in .dlq")
		}
	})
}

// Replay sends a dead letter back to its topic under its key, with its value
// and the headers it came with; the dead-letter headers are taken off and
// the place it was taken from is added.
func TestReplay(t *testing.T) {
	ctx := testContext(t)
	tests := []struct {
		name      string
		selection ReplaySelection
		// want are the items that reach the topic, and from where.
		want map[item]string
	}{
		{
			name:      "one message",
			selection: ReplaySelection{Partition: 0, Offset: 1},
			want:      map[item]string{{"player-1", 2}: "/0/1"},
		},
		{
			name:      "all of them",
			selection: ReplaySelection{All: true},
			want:      map[item]string{{"player-1", 1}: "/0/0", {"player-1", 2}: "/0/1", {"player-2", 1}: "/1/0"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topic := dlqTopics(ctx, t, nil,
				deadLetterRecord(t, "", 0, item{"player-1", 1}, "no bet", "wallet-settlement", 1),
				deadLetterRecord(t, "", 0, item{"player-1", 2}, "no bet", "wallet-settlement", 2),
				deadLetterRecord(t, "", 1, item{"player-2", 1}, "no bet", "wallet-settlement", 3),
			)

			sent, err := Replay(ctx, theStand.KafkaBrokers(t), SASL{}, topic+DLQSuffix, tt.selection)
			if err != nil {
				t.Fatal(err)
			}
			if len(sent) != len(tt.want) {
				t.Errorf("Replay reports %d messages sent, want %d", len(sent), len(tt.want))
			}

			records := readAll(ctx, t, topic, len(tt.want))
			if got := recordsIn(ctx, t, topic); got != int64(len(tt.want)) {
				t.Errorf("the topic holds %d messages, want %d", got, len(tt.want))
			}
			replayed := checkReplayed(t, records, tt.want, topic+DLQSuffix)
			// A key's messages come back in their order.
			if i1, i2 := slices.Index(replayed, item{"player-1", 1}), slices.Index(replayed, item{"player-1", 2}); i1 >= 0 && i2 >= 0 && i1 > i2 {
				t.Errorf("the messages of player-1 came back in the order %v", replayed)
			}

			// The dead-letter topic keeps what it had.
			if got := recordsIn(ctx, t, topic+DLQSuffix); got != 3 {
				t.Errorf("the dead-letter topic holds %d messages after the replay, want the 3 it had", got)
			}
		})
	}
}

// checkReplayed checks every replayed record against want, the items to
// come back and where from, and returns the items in the order read.
func checkReplayed(t *testing.T, records []*kgo.Record, want map[item]string, dlqTopic string) []item {
	t.Helper()
	var replayed []item
	for _, record := range records {
		var i item
		if err := decode(record.Value, &i); err != nil {
			t.Fatalf("the value of a replayed message does not decode: %v", err)
		}
		replayed = append(replayed, i)
		from, wanted := want[i]
		if !wanted {
			t.Errorf("%s was replayed, want %v", i, want)
			continue
		}
		if string(record.Key) != i.key {
			t.Errorf("%s: key %q, want %q", i, record.Key, i.key)
		}
		wantHeaders := []kgo.RecordHeader{
			{Key: HeaderEventType, Value: []byte(stringEvent)},
			{Key: HeaderTraceParent, Value: []byte(sentTrace)},
			{Key: HeaderDLQReplayedFrom, Value: []byte(dlqTopic + from)},
		}
		if !slices.EqualFunc(record.Headers, wantHeaders, func(a, b kgo.RecordHeader) bool {
			return a.Key == b.Key && string(a.Value) == string(b.Value)
		}) {
			t.Errorf("%s: headers %v, want %v", i, record.Headers, wantHeaders)
		}
	}
	return replayed
}

// Replay sends nothing when it must not send everything it was asked to.
func TestReplay_refuses(t *testing.T) {
	ctx := testContext(t)
	keyless := deadLetterRecord(t, "", 1, item{"player-2", 1}, "no bet", "wallet-settlement", 1)
	keyless.Key = nil

	tests := []struct {
		name string
		// settings are those of the topic the dead letters came from.
		settings  map[string]string
		letters   []*kgo.Record
		selection ReplaySelection
		// topicOf names the topic Replay is called with.
		topicOf   func(topic string) string
		wantInErr string
	}{
		{
			name:      "a topic compacted by key",
			settings:  map[string]string{"cleanup.policy": "compact"},
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"selection-1", 1}, "invalid", "line", 1)},
			selection: ReplaySelection{All: true},
			wantInErr: "compacted",
		},
		{
			name:      "a topic compacted and deleted",
			settings:  map[string]string{"cleanup.policy": "compact,delete"},
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"selection-1", 1}, "invalid", "line", 1)},
			selection: ReplaySelection{All: true},
			wantInErr: "compacted",
		},
		{
			name:      "a message without a key, among others",
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"player-1", 1}, "no bet", "wallet-settlement", 1), keyless},
			selection: ReplaySelection{All: true},
			wantInErr: "no key",
		},
		{
			name:      "a place with no message",
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"player-1", 1}, "no bet", "wallet-settlement", 1)},
			selection: ReplaySelection{Partition: 0, Offset: 1},
			wantInErr: "no message at partition 0, offset 1",
		},
		{
			name:      "a name without the suffix",
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"player-1", 1}, "no bet", "wallet-settlement", 1)},
			selection: ReplaySelection{All: true},
			topicOf:   func(topic string) string { return topic },
			wantInErr: "not a dead-letter topic",
		},
		{
			name:      "the dead letters of a topic that does not exist",
			letters:   []*kgo.Record{deadLetterRecord(t, "", 0, item{"player-1", 1}, "no bet", "wallet-settlement", 1)},
			selection: ReplaySelection{All: true},
			topicOf:   func(topic string) string { return topic + "-missing" + DLQSuffix },
			wantInErr: "settings of",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topic := dlqTopics(ctx, t, tt.settings, tt.letters...)
			name := topic + DLQSuffix
			if tt.topicOf != nil {
				name = tt.topicOf(topic)
			}
			sent, err := Replay(ctx, theStand.KafkaBrokers(t), SASL{}, name, tt.selection)
			if err == nil || !strings.Contains(err.Error(), tt.wantInErr) {
				t.Errorf("Replay returned %v, want an error that says %q", err, tt.wantInErr)
			}
			if len(sent) != 0 {
				t.Errorf("Replay reports %d messages sent, want none", len(sent))
			}
			if got := recordsIn(ctx, t, topic); got != 0 {
				t.Errorf("the topic holds %d messages after the refusal, want none", got)
			}
		})
	}
}

// A consumer whose fetches are bounded far below the size of a message still
// reads it: the broker returns the first batch of a partition whole, however
// large. The bounds limit how much is fetched at once, never what can be
// read.
func TestConsumer_messageOverFetch(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.FetchMaxBytes, cfg.FetchMaxPartitionBytes = 1<<10, 1<<10

	large, err := proto.Marshal(wrapperspb.String(strings.Repeat("x", 64<<10) + "/1"))
	if err != nil {
		t.Fatal(err)
	}
	header := []kgo.RecordHeader{{Key: HeaderEventType, Value: []byte(stringEvent)}}
	newWriter(t).write(ctx, t,
		&kgo.Record{Topic: topic, Key: []byte("large"), Value: large, Headers: header},
		eventRecord(t, topic, 0, item{"small", 1}),
	)

	seen := make(chan item, 4)
	start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
		seen <- itemOf(e)
		return nil
	})
	// The two keys go to workers of their own: no order between them.
	got := map[string]int{}
	for range 2 {
		i := receive(t, seen, "both messages")
		got[i.key[:min(len(i.key), 5)]] = len(i.key)
	}
	if got["xxxxx"] != 64<<10 {
		t.Errorf("the large message was not read whole: %v", got)
	}
	if _, read := got["small"]; !read {
		t.Errorf("the small message was not read: %v", got)
	}
}
