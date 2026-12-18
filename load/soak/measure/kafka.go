package measure

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// EndsOf returns the ends of the partitions of the topics, as offsets to
// start reading at.
func EndsOf(ctx context.Context, broker string, topics ...string) (map[string]map[int32]kgo.Offset, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return nil, err
	}
	defer client.Close()
	listCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	ends, err := kadm.NewClient(client).ListEndOffsets(listCtx, topics...)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("the ends of %v: %w", topics, err)
	}
	offsets := map[string]map[int32]kgo.Offset{}
	ends.Each(func(end kadm.ListedOffset) {
		if offsets[end.Topic] == nil {
			offsets[end.Topic] = map[int32]kgo.Offset{}
		}
		offsets[end.Topic][end.Partition] = kgo.NewOffset().At(end.Offset)
	})
	for _, topic := range topics {
		if len(offsets[topic]) == 0 {
			return nil, fmt.Errorf("the topic %s has no partitions: `make up` declares it", topic)
		}
	}
	return offsets, nil
}

// kafkaTopTopics is how many topics the report names by their growth.
const kafkaTopTopics = 3

// KafkaLog is what the broker's log directories hold by Kafka's own count:
// the bytes in every partition's segments, in all and by topic. It leaves
// out the index files the broker sizes in advance for every open segment,
// which docker ps counts whole though they take almost no disk.
type KafkaLog struct {
	Bytes   int64
	ByTopic map[string]int64
}

// LogSize asks the broker what its log directories hold.
func LogSize(ctx context.Context, broker string) (KafkaLog, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		return KafkaLog{}, err
	}
	defer client.Close()
	describeCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	dirs, err := kadm.NewClient(client).DescribeAllLogDirs(describeCtx, nil)
	if err != nil {
		return KafkaLog{}, fmt.Errorf("the log directories of the broker: %w", err)
	}
	for _, ofBroker := range dirs {
		if err := ofBroker.Error(); err != nil {
			return KafkaLog{}, fmt.Errorf("a log directory of the broker: %w", err)
		}
	}
	held := KafkaLog{ByTopic: map[string]int64{}}
	dirs.Each(func(dir kadm.DescribedLogDir) {
		dir.Topics.Each(func(partition kadm.DescribedLogDirPartition) {
			held.Bytes += partition.Size
			held.ByTopic[partition.Topic] += partition.Size
		})
	})
	return held, nil
}

// KafkaLogGrowth is how the broker's log changed over a run. No budget
// judges it: on the stand, retention bounds the log.
type KafkaLogGrowth struct {
	AtStartMiB float64 `json:"at_start_mib"`
	AtEndMiB   float64 `json:"at_end_mib"`
	// GrowthMiB is the net change, with its sign: what the run wrote less
	// what retention and compaction removed meanwhile. On a stand an earlier
	// run left hours before, its segments expire during the run, and a run
	// that wrote 30 MiB can show none or less than none.
	GrowthMiB float64 `json:"growth_mib"`
	// TopTopics are the topics that grew most, the largest growth first.
	TopTopics []TopicGrowth `json:"top_topics"`
}

// TopicGrowth is how much one topic grew over a run, net as the log's own
// growth is.
type TopicGrowth struct {
	Topic     string  `json:"topic"`
	GrowthMiB float64 `json:"growth_mib"`
}

// KafkaLogGrowthOf compares the log at the start of a run with the log at
// its end. A topic that retention or compaction shrank in between has not
// grown and is left out of the top topics.
func KafkaLogGrowthOf(start, end KafkaLog) KafkaLogGrowth {
	grown := make([]TopicGrowth, 0, len(end.ByTopic))
	for topic, bytes := range end.ByTopic {
		if added := bytes - start.ByTopic[topic]; added > 0 {
			grown = append(grown, TopicGrowth{Topic: topic, GrowthMiB: float64(added) / MiB})
		}
	}
	slices.SortFunc(grown, func(a, b TopicGrowth) int {
		return cmp.Or(cmp.Compare(b.GrowthMiB, a.GrowthMiB), strings.Compare(a.Topic, b.Topic))
	})
	return KafkaLogGrowth{
		AtStartMiB: float64(start.Bytes) / MiB,
		AtEndMiB:   float64(end.Bytes) / MiB,
		GrowthMiB:  float64(end.Bytes-start.Bytes) / MiB,
		TopTopics:  grown[:min(len(grown), kafkaTopTopics)],
	}
}

// HeaderValue is the value of the record's header of that name, empty when
// it has none.
func HeaderValue(record *kgo.Record, name string) string {
	for _, h := range record.Headers {
		if h.Key == name {
			return string(h.Value)
		}
	}
	return ""
}
