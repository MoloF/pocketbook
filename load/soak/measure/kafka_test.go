package measure

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A MiB written to a topic shows in the broker's log by Kafka's own count:
// in the topic, and in the total.
func TestLogSize(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	broker := theStand.KafkaBrokers(t)[0]
	topic := theStand.NewTopic(ctx, t, 1)

	before, err := LogSize(ctx, broker)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.DefaultProduceTopic(topic),
		// The log then holds the values byte for byte.
		kgo.ProducerBatchCompression(kgo.NoCompression()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	// Sixty-four values of 16 KiB, stamped with the time they are sent:
	// retention takes nothing of them.
	value := bytes.Repeat([]byte{'x'}, 16<<10)
	records := make([]*kgo.Record, 64)
	for i := range records {
		records[i] = &kgo.Record{Value: value}
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatalf("write a MiB to %s: %v", topic, err)
	}

	after, err := LogSize(ctx, broker)
	if err != nil {
		t.Fatal(err)
	}
	growth := KafkaLogGrowthOf(before, after)
	if len(growth.TopTopics) == 0 || growth.TopTopics[0].Topic != topic {
		t.Fatalf("the topics that grew most are %+v, want %s first", growth.TopTopics, topic)
	}
	// The batches and the records have headers of their own on top of the
	// values.
	if grown := growth.TopTopics[0].GrowthMiB; grown < 1 || grown > 1.01 {
		t.Errorf("%s grew by %s MiB, want 1 MiB and the headers", topic, Format(grown))
	}
	if growth.GrowthMiB < growth.TopTopics[0].GrowthMiB {
		t.Errorf("the log grew by %s MiB in all, less than %s alone", Format(growth.GrowthMiB), topic)
	}
}

// The topics that grew most come largest first, by name when two grew
// alike; a topic retention shrank, or one that did not grow, is left out.
func TestKafkaLogGrowthOf(t *testing.T) {
	start := KafkaLog{
		Bytes:   11 * MiB,
		ByTopic: map[string]int64{"bet.events": 4 * MiB, "feed.odds": 6 * MiB, "line.odds": MiB},
	}
	end := KafkaLog{
		Bytes: 17 * MiB,
		ByTopic: map[string]int64{
			"bet.events": 6 * MiB, "feed.odds": 2 * MiB, "line.odds": MiB,
			"wallet.events": MiB, "settlement.events": 3 * MiB, "player.events": MiB, "feed.results": 3 * MiB,
		},
	}

	want := KafkaLogGrowth{
		AtStartMiB: 11, AtEndMiB: 17, GrowthMiB: 6,
		TopTopics: []TopicGrowth{
			{Topic: "feed.results", GrowthMiB: 3},
			{Topic: "settlement.events", GrowthMiB: 3},
			{Topic: "bet.events", GrowthMiB: 2},
		},
	}
	if got := KafkaLogGrowthOf(start, end); !reflect.DeepEqual(got, want) {
		t.Errorf("KafkaLogGrowthOf = %+v, want %+v", got, want)
	}
}
