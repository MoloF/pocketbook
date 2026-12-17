package events

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the repository's root from this package's directory.
const repoRoot = "../../.."

// theStand is the package's Kafka broker, set by TestMain before the first
// test.
var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// produce writes one record to the topic as its owner does: a nil value is
// a tombstone.
func produce(t *testing.T, topic, key, eventType string, value []byte) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	message := kafkax.Message{Topic: topic, Key: key, EventType: eventType, Payload: value}
	if _, err := producer.Send(ctx, []kafkax.Message{message}); err != nil {
		t.Fatalf("produce to %s: %v", topic, err)
	}
}
