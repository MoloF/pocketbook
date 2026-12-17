package realtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// PRA-STAB-WATCHDOG: a turn of the hub that hangs, here on its lock, is
// reported as a stall of the loop realtime-hub.
func TestAHangingHubIsAStallOfItsLoop(t *testing.T) {
	watchdog, err := obs.NewWatchdog(discardLogger, obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	line := NewLine(time.Now)
	line.StartFrom(map[int32]int64{})
	h := newHub(line, 10, 5, 10)
	reader := &lineReader{topic: "line.odds", hub: h, logger: discardLogger, watchdog: watchdog, skipped: newSkippedCounter(), hubTurn: 50 * time.Millisecond}
	value, err := proto.Marshal(state("s1", "e1", "m1", "1.85", statusOpen, 1))
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: "line.odds", Key: []byte("s1"), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineEventType)}}}

	h.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		reader.readWatched(record, 1)
	}()
	stalls := func() float64 {
		var total float64
		for _, collector := range watchdog.Collectors() {
			total += counterValue(t, collector, map[string]string{"loop": watchdogHub})
		}
		return total
	}
	standtest.Eventually(t, 10*time.Second, `watchdog_stalls_total{loop="realtime-hub"} counts the hanging turn`, func() bool { return stalls() == 1 })
	h.mu.Unlock()
	<-done
	if line.Selections() != 1 {
		t.Errorf("the turn did not apply its state once the hub was free")
	}
}

// PRA-STAB-WATCHDOG: the restore of the line and the reading of the personal
// events are watched too. A fetch whose messages wait for a hub that hangs is
// reported as a stall of realtime-restore while the line is read back, and
// as one of realtime-events. The time of a fetch is fixed, so the test waits
// it out.
func TestHangingReadersAreStallsOfTheirLoops(t *testing.T) {
	cfg := kafkaConfig(t)
	kafka := newProducer(t)
	owner := newPlayer()
	kafka.lineState(cfg.topics.line, "s1", uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), "1.85", 1)

	watchdog, err := obs.NewWatchdog(discardLogger, obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	line := NewLine(time.Now)
	h := newHub(line, 10, 5, 10)
	skipped := newSkippedCounter()
	lines := &lineReader{brokers: cfg.KafkaBrokers, topic: cfg.topics.line, hub: h, logger: discardLogger, watchdog: watchdog, skipped: skipped, hubTurn: hubTurnTimeout, leaveWithin: leaveTimeout}
	events := newEventReader(cfg.KafkaBrokers, cfg.topics.bets, cfg.topics.wallet, h, discardLogger, watchdog, skipped, leaveTimeout)
	// The reader of the personal events starts at the ends of its topics,
	// taken at its start: b1 is written right after, before any partition
	// starts, so the reader gets it whenever its group joins.
	b1 := betRecord(t, cfg.topics.bets, owner, "b1")
	events.tookEnds = func() {
		if err := kafka.send(b1); err != nil {
			t.Errorf("write b1: %v", err)
		}
	}

	h.mu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			h.mu.Unlock()
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	var readers sync.WaitGroup
	readers.Go(func() { lines.run(ctx) })
	readers.Go(func() { events.run(ctx) })
	t.Cleanup(func() {
		unlock()
		cancel()
		readers.Wait()
	})

	stalls := func(loop string) float64 {
		var total float64
		for _, collector := range watchdog.Collectors() {
			total += counterValue(t, collector, map[string]string{"loop": loop})
		}
		return total
	}
	standtest.Eventually(t, time.Minute, "both readers report their hanging fetch", func() bool {
		return stalls(watchdogRestore) >= 1 && stalls(watchdogEvents) >= 1
	})
	unlock()
	select {
	case <-line.Ready():
	case <-time.After(30 * time.Second):
		t.Fatal("the line is not read back once the hub is free")
	}
}
