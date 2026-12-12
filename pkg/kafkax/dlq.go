package kafkax

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The way back out of a dead-letter topic (DEC-100135). A message lands there
// when a group could never process it; once the cause is fixed, Replay sends
// it back to its topic, and the group processes it then.
//
// Every group of the topic reads the copy, not only the one that failed. Each
// of them drops what it has processed before, by its inbox or by a version,
// and the group that failed has nothing of the message: it processes it as
// new. A topic compacted by key is the exception, and Replay refuses it: the
// copy would become the latest message of its key there, and an older state
// would win over every state written after it.

// DeadLetter is one message of a dead-letter topic as ListDeadLetters and
// Replay report it: where it lies and what its headers say, without its body.
type DeadLetter struct {
	// Partition and Offset are where the message lies in the dead-letter
	// topic: what Replay is told to send.
	Partition int32
	Offset    int64
	Key       string
	EventType string
	// Reason, Group, SourcePartition and SourceOffset are the headers the
	// consumer added on the way in: why, in which group, and where the
	// message lay in its own topic. Empty when the message lacks one.
	Reason          string
	Group           string
	SourcePartition string
	SourceOffset    string

	record *kgo.Record
}

// ReplaySelection says what Replay sends: every message of the dead-letter
// topic, or the one at Partition and Offset.
type ReplaySelection struct {
	All       bool
	Partition int32
	Offset    int64
}

// ListDeadLetters returns the messages of the dead-letter topic, partition
// after partition, each in the order of its offsets. It reads from the start
// of every partition up to the end the broker names at the call: a message
// written later is not waited for. It joins no group and commits nothing.
//
// ctx is the deadline of the whole read.
func ListDeadLetters(ctx context.Context, brokers []string, topic string) ([]DeadLetter, error) {
	if _, err := sourceTopic(topic); err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("kafka dlq: %w", err)
	}
	defer client.Close()
	return readDeadLetters(ctx, brokers, kadm.NewClient(client), topic)
}

// Replay sends messages of the dead-letter topic back to the topic they came
// from, the name of the dead-letter topic without DLQSuffix, and returns what
// it sent. A message goes back with its key, its value and its headers, but
// for the headers of the dead-letter topic, which are taken off, and with
// HeaderDLQReplayedFrom, which says where it was taken from. Its key puts it
// into the partition of its key, behind every message of the key written
// since.
//
// It sends nothing, and says why, when the topic is compacted by key, when a
// message has no key and so would land on any partition, when a message
// would be too large to send, or when the selection names no message. A send
// that failed in the middle may have written a part: Replay sends the
// messages of a partition in their order, and a part is the first ones.
// Sending them again writes copies, which the groups drop.
//
// ctx is the deadline of the whole replay.
func Replay(ctx context.Context, brokers []string, topic string, selection ReplaySelection) ([]DeadLetter, error) {
	source, err := sourceTopic(topic)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(append(producerOptions(), kgo.SeedBrokers(brokers...))...)
	if err != nil {
		return nil, fmt.Errorf("kafka dlq: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	if err := checkReplayable(ctx, admin, source); err != nil {
		return nil, err
	}
	letters, err := readDeadLetters(ctx, brokers, admin, topic)
	if err != nil {
		return nil, err
	}
	if !selection.All {
		at := slices.IndexFunc(letters, func(l DeadLetter) bool {
			return l.Partition == selection.Partition && l.Offset == selection.Offset
		})
		if at < 0 {
			return nil, fmt.Errorf("kafka dlq: %s has no message at partition %d, offset %d", topic, selection.Partition, selection.Offset)
		}
		letters = letters[at : at+1]
	}

	records := make([]*kgo.Record, len(letters))
	for i, letter := range letters {
		if records[i], err = replayRecord(topic, source, letter); err != nil {
			return nil, err
		}
	}
	if sent, err := produce(ctx, client, records); err != nil {
		return letters[:sent], fmt.Errorf("kafka dlq: %d of %d messages sent to %s, then: %w", sent, len(records), source, err)
	}
	return letters, nil
}

// sourceTopic returns the topic whose dead letters the named topic holds.
func sourceTopic(topic string) (string, error) {
	source, found := strings.CutSuffix(topic, DLQSuffix)
	if !found || source == "" {
		return "", fmt.Errorf("kafka dlq: %q is not a dead-letter topic: its name does not end in %q", topic, DLQSuffix)
	}
	return source, nil
}

// checkReplayable refuses a topic that is compacted by key, and one that does
// not exist.
func checkReplayable(ctx context.Context, admin *kadm.Client, source string) error {
	configs, err := admin.DescribeTopicConfigs(ctx, source)
	if err != nil {
		return fmt.Errorf("kafka dlq: read the settings of %s: %w", source, err)
	}
	config, err := configs.On(source, nil)
	if err != nil {
		return fmt.Errorf("kafka dlq: read the settings of %s: %w", source, err)
	}
	if config.Err != nil {
		return fmt.Errorf("kafka dlq: read the settings of %s: %w", source, config.Err)
	}
	for _, setting := range config.Configs {
		if setting.Key == "cleanup.policy" && setting.Value != nil && strings.Contains(*setting.Value, "compact") {
			return fmt.Errorf("kafka dlq: %s is compacted by key (cleanup.policy=%s): a replayed message would become the latest state of its key, so it is not replayed", source, *setting.Value)
		}
	}
	return nil
}

// replayRecord is the message of a dead letter on its way back to its topic.
func replayRecord(topic, source string, letter DeadLetter) (*kgo.Record, error) {
	if letter.Key == "" {
		return nil, fmt.Errorf("kafka dlq: the message at partition %d, offset %d has no key: it would land on any partition and lose its order", letter.Partition, letter.Offset)
	}
	headers := make([]kgo.RecordHeader, 0, len(letter.record.Headers)+1)
	for _, h := range letter.record.Headers {
		if !strings.HasPrefix(h.Key, dlqHeaderPrefix) {
			headers = append(headers, h)
		}
	}
	from := topic + "/" + strconv.FormatInt(int64(letter.Partition), 10) + "/" + strconv.FormatInt(letter.Offset, 10)
	headers = append(headers, kgo.RecordHeader{Key: HeaderDLQReplayedFrom, Value: []byte(from)})

	record := &kgo.Record{Topic: source, Key: letter.record.Key, Value: letter.record.Value, Headers: headers}
	size := len(record.Key) + len(record.Value)
	for _, h := range record.Headers {
		size += len(h.Key) + len(h.Value)
	}
	// The limit of Send, for the same reason: a record too large for a
	// batch is refused by the client alone, after the others are handed
	// over.
	if size > MaxMessageBytes {
		return nil, fmt.Errorf("kafka dlq: the message at partition %d, offset %d is %d bytes, more than the %d a message may have", letter.Partition, letter.Offset, size, MaxMessageBytes)
	}
	return record, nil
}

// readDeadLetters reads the topic from the start of every partition up to its
// end at the call. The dead-letter topics are written without transactions,
// so the offsets of a partition follow each other and the last one before
// the end is a message.
func readDeadLetters(ctx context.Context, brokers []string, admin *kadm.Client, topic string) ([]DeadLetter, error) {
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("kafka dlq: the start of %s: %w", topic, err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, fmt.Errorf("kafka dlq: the end of %s: %w", topic, err)
	}
	if err := errors.Join(starts.Error(), ends.Error()); err != nil {
		return nil, fmt.Errorf("kafka dlq: the offsets of %s: %w", topic, err)
	}

	// next is the offset still to be read of every partition that has
	// something to read; end is where its reading stops.
	next, end := map[int32]int64{}, map[int32]int64{}
	from := map[int32]kgo.Offset{}
	ends.Each(func(o kadm.ListedOffset) {
		start, _ := starts.Lookup(topic, o.Partition)
		if o.Offset > start.Offset {
			next[o.Partition], end[o.Partition] = start.Offset, o.Offset
			from[o.Partition] = kgo.NewOffset().At(start.Offset)
		}
	})
	if len(from) == 0 {
		return nil, nil
	}

	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}),
		// The bounds of the consumers of the package: a dead-letter topic
		// holds messages of up to the same size.
		kgo.FetchMaxBytes(DefaultConsumerConfig().FetchMaxBytes),
		kgo.FetchMaxPartitionBytes(DefaultConsumerConfig().FetchMaxPartitionBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka dlq: %w", err)
	}
	defer reader.Close()

	byPartition := map[int32][]DeadLetter{}
	for len(next) > 0 {
		fetches := reader.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("kafka dlq: read %s: %w", topic, err)
		}
		if err := fetches.Err(); err != nil {
			return nil, fmt.Errorf("kafka dlq: read %s: %w", topic, err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			want, reading := next[record.Partition]
			if !reading || record.Offset < want {
				return
			}
			byPartition[record.Partition] = append(byPartition[record.Partition], deadLetterOf(record))
			next[record.Partition] = record.Offset + 1
			if record.Offset+1 >= end[record.Partition] {
				delete(next, record.Partition)
			}
		})
	}

	var letters []DeadLetter
	for _, partition := range slices.Sorted(maps.Keys(byPartition)) {
		letters = append(letters, byPartition[partition]...)
	}
	return letters, nil
}

func deadLetterOf(record *kgo.Record) DeadLetter {
	return DeadLetter{
		Partition:       record.Partition,
		Offset:          record.Offset,
		Key:             string(record.Key),
		EventType:       header(record, HeaderEventType),
		Reason:          header(record, HeaderDLQReason),
		Group:           header(record, HeaderDLQGroup),
		SourcePartition: header(record, HeaderDLQPartition),
		SourceOffset:    header(record, HeaderDLQOffset),
		record:          record,
	}
}
