package events

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../../.."

// waitTimeout is how long a test waits for what a reader or a consumer does.
const waitTimeout = 30 * time.Second

// theStand is the Kafka of the package. It is set by TestMain.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a reader
// that has read back and a consumer that has returned from Run must have
// closed their clients.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// discard is a logger and a watchdog whose lines nobody reads.
func discard(t *testing.T) (*slog.Logger, *obs.Watchdog) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	return logger, watchdog
}

// recordsOf returns how many records the topic holds: the sum of its
// partitions' ends, which start at zero in a test's topic.
func recordsOf(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	ends, err := admin(t).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	ends.Each(func(end kadm.ListedOffset) { sum += end.Offset })
	return sum
}

// committedOf adds up the offsets the group has committed in the topic.
func committedOf(ctx context.Context, t *testing.T, group, topic string) int64 {
	t.Helper()
	offsets, err := admin(t).FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	offsets.Each(func(offset kadm.OffsetResponse) {
		if offset.Topic == topic && offset.Err == nil && offset.At > 0 {
			sum += offset.At
		}
	})
	return sum
}

// admin returns an admin client of the package's broker, closed when the
// test ends.
func admin(t *testing.T) *kadm.Client {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return kadm.NewClient(client)
}
