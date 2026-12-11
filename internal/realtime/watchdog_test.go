package realtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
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
	h := newHub(line, 10, 10)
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
	eventually(t, 10*time.Second, `watchdog_stalls_total{loop="realtime-hub"} counts the hanging turn`, func() bool { return stalls() == 1 })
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
	kafka.lineState(cfg.topics.line, "s1", uuid.NewString(), uuid.NewString(), "1.85", 1)
	// The reader of the personal events starts from the first message
	// written after its start, and finds it by its time once its group has
	// the partitions: by the time it looks, the event is there. An event
	// written while it looks may fall between the lookup by time and the one
	// of the end, which kgo makes apart, and be passed by.
	started := time.Now()
	kafka.publish(cfg.topics.bets, owner.id, betAcceptedType, &betv1.BetAccepted{Envelope: envelope(owner.brand), BetId: "b1", PlayerId: owner.id})

	watchdog, err := obs.NewWatchdog(discardLogger, obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	line := NewLine(time.Now)
	h := newHub(line, 10, 10)
	skipped := newSkippedCounter()
	lines := &lineReader{brokers: cfg.KafkaBrokers, topic: cfg.topics.line, hub: h, logger: discardLogger, watchdog: watchdog, skipped: skipped, hubTurn: hubTurnTimeout, leaveWithin: leaveTimeout}
	events := &eventReader{brokers: cfg.KafkaBrokers, bets: cfg.topics.bets, wallet: cfg.topics.wallet, hub: h, logger: discardLogger, watchdog: watchdog, skipped: skipped, started: started, leaveWithin: leaveTimeout}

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
	eventually(t, time.Minute, "both readers report their hanging fetch", func() bool {
		return stalls(watchdogRestore) >= 1 && stalls(watchdogEvents) >= 1
	})
	unlock()
	select {
	case <-line.Ready():
	case <-time.After(30 * time.Second):
		t.Fatal("the line is not read back once the hub is free")
	}
}
