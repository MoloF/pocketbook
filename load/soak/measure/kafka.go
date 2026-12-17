package measure

import (
	"context"
	"fmt"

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
