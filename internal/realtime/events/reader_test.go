package events

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/internal/realtime/realtimetest"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// stalls is how many stalls of the loop the watchdog has counted.
func stalls(t *testing.T, watchdog *obs.Watchdog, loop string) float64 {
	t.Helper()
	var total float64
	for _, collector := range watchdog.Collectors() {
		total += realtimetest.CounterValue(t, collector, map[string]string{"loop": loop})
	}
	return total
}

func defaultWatchdog(t *testing.T) *obs.Watchdog {
	t.Helper()
	watchdog, err := obs.NewWatchdog(discardLogger, obs.DefaultWatchdogConfig())
	if err != nil {
		t.Fatal(err)
	}
	return watchdog
}

// testWatchdog is a watchdog that counts a stall after 50 ms.
func testWatchdog(t *testing.T) *obs.Watchdog {
	t.Helper()
	watchdog, err := obs.NewWatchdog(discardLogger, obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return watchdog
}

// A turn of the hub that hangs, here on its lock, is reported as a stall of
// the loop realtime-hub.
func TestReadWatched_hubStall(t *testing.T) {
	watchdog := testWatchdog(t)
	h, l := testHub(true)
	reader := NewLineReader(Config{LineTopic: "line.odds"}, l, h, NewSkippedCounter(), discardLogger, watchdog)
	reader.hubTurn = 50 * time.Millisecond
	value, err := proto.Marshal(realtimetest.State("s1", "e1", "m1", "1.85", linev1.MarketStatus_MARKET_STATUS_OPEN, 1))
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: "line.odds", Key: []byte("s1"), Value: value, Headers: []kgo.RecordHeader{{Key: kafkax.HeaderEventType, Value: []byte(lineEventType)}}}

	release := holdHub(t, h)
	done := make(chan struct{})
	go func() {
		defer close(done)
		reader.readWatched(record, 1)
	}()
	standtest.Eventually(t, 10*time.Second, `watchdog_stalls_total{loop="realtime-hub"} counts the hanging turn`, func() bool {
		return stalls(t, watchdog, watchdogHub) == 1
	})
	release()
	<-done
	if l.Selections() != 1 {
		t.Errorf("the turn did not apply its state once the hub was free")
	}
}

// The restore of the line and the reading of the personal events are watched
// too. A fetch whose messages wait for a hub that hangs is reported as a
// stall of realtime-restore while the line is read back, and as one of
// realtime-events. The time of a fetch is fixed, so the test waits it out.
func TestRun_hangingHubStalls(t *testing.T) {
	cfg := testConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.Brokers)
	owner := realtimetest.NewPlayer()
	kafka.LineState(cfg.LineTopic, "s1", uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), "1.85", 1)

	watchdog := testWatchdog(t)
	h, l := testHub(false)
	skipped := NewSkippedCounter()
	lines := NewLineReader(cfg, l, h, skipped, discardLogger, watchdog)
	events := NewPersonalReader(cfg, h, skipped, discardLogger, watchdog)
	// The reader of the personal events starts at its topics' ends, taken at
	// its start: b1 is written right after, before any partition starts, so
	// the reader gets it whenever its group joins.
	b1 := realtimetest.BetRecord(t, cfg.BetTopic, owner, "b1")
	events.tookEnds = func() {
		if err := kafka.Send(b1); err != nil {
			t.Errorf("write b1: %v", err)
		}
	}

	release := holdHub(t, h)
	ctx, cancel := context.WithCancel(context.Background())
	var readers sync.WaitGroup
	readers.Go(func() { lines.Run(ctx) })
	readers.Go(func() { events.Run(ctx) })
	t.Cleanup(func() {
		release()
		cancel()
		readers.Wait()
	})

	standtest.Eventually(t, time.Minute, "both readers report their hanging fetch", func() bool {
		return stalls(t, watchdog, watchdogRestore) >= 1 && stalls(t, watchdog, watchdogEvents) >= 1
	})
	release()
	select {
	case <-l.Ready():
	case <-time.After(30 * time.Second):
		t.Fatal("the line is not read back once the hub is free")
	}
}

// The personal events start at the ends their partitions had when the reader
// started, by offset. A message written after the ends were taken and before
// any partition started, while the group joins, is read, even when its
// producer's clock is an hour behind; one written before the start is not.
func TestPersonalReader_writtenAsItStarts(t *testing.T) {
	cfg := testConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.Brokers)
	owner := realtimetest.NewPlayer()
	kafka.Raw(realtimetest.BetRecord(t, cfg.BetTopic, owner, "before-the-start"))

	h, _ := testHub(true)
	mine := connected(h, owner)
	events := NewPersonalReader(cfg, h, NewSkippedCounter(), discardLogger, defaultWatchdog(t))
	// Built here: the hook runs on the reader's goroutine, where the test
	// may not stop.
	record := realtimetest.BetRecord(t, cfg.BetTopic, owner, "as-the-group-joins")
	record.Timestamp = time.Now().Add(-time.Hour)
	events.tookEnds = func() {
		if err := kafka.Send(record); err != nil {
			t.Errorf("write the event as the group joins: %v", err)
		}
	}
	runUntilCleanup(t, events.Run)

	var got []string
	standtest.Eventually(t, 30*time.Second, "the event written as the group joins reaches the player", func() bool {
		for _, data := range eventData(t, mine) {
			got = append(got, string(data))
		}
		return slices.ContainsFunc(got, func(data string) bool { return strings.Contains(data, `"bet_id":"as-the-group-joins"`) })
	})
	if want := []string{`{"kind":"bet","bet_id":"as-the-group-joins","status":"accepted"}`}; !slices.Equal(got, want) {
		t.Errorf("the player got %v, want %v: the one before the start is not shown", got, want)
	}
}

// A reader whose group lost its membership goes on where it stopped when the
// group gets its partitions again. Its connections to Kafka are cut: its
// heartbeats fail, and once they have failed for the group's session the
// client takes its partitions as lost. The cut lasts one session more, so
// the coordinator has dropped the member as well, and the group joins again
// once the connections are mended. The player gets the event written during
// the cut, and the one before it only once.
func TestPersonalReader_lostGroupGoesOn(t *testing.T) {
	cfg := testConfig(t)
	kafka := realtimetest.NewProducer(t, cfg.Brokers)
	owner := realtimetest.NewPlayer()
	h, _ := testHub(true)
	mine := connected(h, owner)
	events := NewPersonalReader(cfg, h, NewSkippedCounter(), discardLogger, defaultWatchdog(t))
	cut := &cutter{}
	var lost, assigned atomic.Int64
	events.options = []kgo.Opt{
		kgo.Dialer(cut.dial),
		kgo.SessionTimeout(6 * time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) { lost.Add(1) }),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { assigned.Add(1) }),
	}
	runUntilCleanup(t, events.Run)
	// Mended before the reader stops: it leaves its group on the way out.
	t.Cleanup(cut.mend)

	var got []string
	receive := func(betID string) {
		t.Helper()
		standtest.Eventually(t, 30*time.Second, betID+" reaches the player", func() bool {
			for _, data := range eventData(t, mine) {
				var event personal.Bet
				if err := json.Unmarshal(data, &event); err != nil {
					t.Fatal(err)
				}
				got = append(got, event.BetID)
			}
			return slices.Contains(got, betID)
		})
	}
	standtest.Eventually(t, 30*time.Second, "the reader knows where it starts", events.IsReady)
	kafka.Raw(realtimetest.BetRecord(t, cfg.BetTopic, owner, "before"))
	receive("before")

	cut.cutOff()
	kafka.Raw(realtimetest.BetRecord(t, cfg.BetTopic, owner, "during"))
	standtest.Eventually(t, 30*time.Second, "the reader takes its partitions as lost", func() bool { return lost.Load() > 0 })
	time.Sleep(6 * time.Second)
	cut.mend()
	receive("during")
	kafka.Raw(realtimetest.BetRecord(t, cfg.BetTopic, owner, "after"))
	receive("after")

	if lost.Load() == 0 || assigned.Load() < 2 {
		t.Fatalf("the group lost its partitions %d times and got them %d times, want it to lose them and get them again", lost.Load(), assigned.Load())
	}
	if want := []string{"before", "during", "after"}; !slices.Equal(got, want) {
		t.Errorf("the player got %v, want %v: nothing written during the cut lost, nothing before it again", got, want)
	}
}

// runUntilCleanup runs run on a goroutine until the test ends.
func runUntilCleanup(t *testing.T, run func(context.Context)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// cutter dials Kafka for a client and can cut it off: its connections close,
// and no new one opens until it is mended.
type cutter struct {
	mu    sync.Mutex
	off   bool
	conns []net.Conn
}

func (c *cutter) dial(ctx context.Context, network, host string) (net.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.off {
		return nil, errors.New("cut off from Kafka")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, host)
	if err == nil {
		c.conns = append(c.conns, conn)
	}
	return conn, err
}

func (c *cutter) cutOff() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off = true
	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = nil
}

func (c *cutter) mend() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.off = false
}
