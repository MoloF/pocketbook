package kafkax

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// orderCheck is what the handler of a test calls around its work. It keeps
// the rule of RM-0004 AC-04 as the messages come: a message of a key is not started
// before the one before it, of the same key, is finished.
type orderCheck struct {
	mu sync.Mutex
	// handling is the message of a key that is being handled now.
	handling map[string]int
	// finished is the last finished message of a key.
	finished map[string]int
	started  map[string]int // messages started so far, by key
	broken   []string

	// processed gets every finished message.
	processed chan item
}

func newOrderCheck(messages int) *orderCheck {
	return &orderCheck{
		handling:  map[string]int{},
		finished:  map[string]int{},
		started:   map[string]int{},
		processed: make(chan item, messages),
	}
}

func (o *orderCheck) start(i item) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started[i.key]++
	if now := o.handling[i.key]; now != 0 {
		o.broken = append(o.broken, fmt.Sprintf("%s was started while %s/%d was being handled", i, i.key, now))
	}
	if i.seq != o.finished[i.key]+1 {
		o.broken = append(o.broken, fmt.Sprintf("%s was started after %s/%d", i, i.key, o.finished[i.key]))
	}
	o.handling[i.key] = i.seq
}

func (o *orderCheck) finish(i item) {
	o.mu.Lock()
	o.handling[i.key] = 0
	o.finished[i.key] = i.seq
	o.mu.Unlock()
	o.processed <- i
}

func (o *orderCheck) startedOf(key string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.started[key]
}

// check fails the test if the order of any key was broken or a key did not
// get all of its messages, each once.
func (o *orderCheck) check(t *testing.T, perKey map[string]int) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	for n, broken := range o.broken {
		if n == 10 {
			t.Errorf("and %d more", len(o.broken)-n)
			break
		}
		t.Error(broken)
	}
	for key, want := range perKey {
		if o.finished[key] != want || o.started[key] != want {
			t.Errorf("key %s: %d messages started, the last finished is %d; want %d of both", key, o.started[key], o.finished[key], want)
		}
	}
}

// RM-0004 AC-04: with several workers the messages of one key are processed in
// the order they were written, while the other keys go on.
//
// Three partitions, four workers each. The handler holds the first message
// of one key. Every other key, in the same partition and in the others, is
// processed to its end meanwhile, and of the held key nothing else is even
// started: its messages wait behind the first one, with the same worker.
func TestOrderPerKeyWithWorkers(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 3)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = testTimeout // the held message is not cut off

	const (
		held         = "held"
		heldMessages = 20 // fewer than a queue holds: the partition is not paused
		perKey       = 40
	)
	if cfg.Workers != 4 || heldMessages > cfg.QueueSize {
		t.Fatalf("the test is written for 4 workers and a queue of at least %d", heldMessages)
	}

	// Partition 0 holds the held key and six keys of the other workers of
	// that partition: they have nothing to wait for. Partitions 1 and 2
	// hold ten keys each.
	keysOf := map[int32][]string{0: nil, 1: nil, 2: nil}
	for n := 0; len(keysOf[0]) < 6; n++ {
		key := fmt.Sprintf("neighbour-%d", n)
		if workerOf([]byte(key), cfg.Workers) != workerOf([]byte(held), cfg.Workers) {
			keysOf[0] = append(keysOf[0], key)
		}
	}
	for n := range 20 {
		partition := int32(1 + n%2)
		keysOf[partition] = append(keysOf[partition], fmt.Sprintf("far-%d", n))
	}

	// Written round by round, so the keys are mixed in every partition.
	var records []*kgo.Record
	want := map[string]int{held: heldMessages}
	for seq := 1; seq <= perKey; seq++ {
		if seq <= heldMessages {
			records = append(records, eventRecord(t, topic, 0, item{held, seq}))
		}
		for partition, keys := range keysOf {
			for _, key := range keys {
				records = append(records, eventRecord(t, topic, partition, item{key, seq}))
				want[key] = perKey
			}
		}
	}
	newWriter(t).write(ctx, t, records...)

	order := newOrderCheck(len(records))
	release := make(chan struct{})
	consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		order.start(i)
		if i == (item{held, 1}) {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		order.finish(i)
		return nil
	})

	// Every other key runs to its end while the held one stands.
	for range len(records) - heldMessages {
		if i := receive(t, order.processed, "the messages of the other keys"); i.key == held {
			t.Fatalf("%s was processed while the first message of its key is still being handled", i)
		}
	}
	// The messages of the held key were written among the others of
	// partition 0, so the consumer has taken them all by now.
	if started := order.startedOf(held); started != 1 {
		t.Errorf("%d messages of the held key were started, want only the first", started)
	}

	close(release)
	for range heldMessages {
		if i := receive(t, order.processed, "the messages of the held key"); i.key != held {
			t.Errorf("%s was processed twice", i)
		}
	}
	consumer.stop(t)
	order.check(t, want)
}

// RM-0004 AC-05: a full queue of a worker stops the reading of its partition.
//
// The handler of one partition stands. After the consumer has signalled
// that the partition is paused, it holds no more of its messages than the
// queues and the workers have room for, and takes no more of them while it
// goes on reading the other partition. Once the handler is let go,
// everything is processed, each message once and in the order of its key:
// what was fetched and not taken when the partition was paused is read
// again, none of it lost and none of it twice.
func TestBackpressure(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 2)
	cfg := testConfig(t, topic)
	cfg.Workers = 4
	cfg.QueueSize = 8
	cfg.HandlerTimeout = testTimeout // the messages that stand are not cut off
	const (
		stuck int32 = 0
		free  int32 = 1

		stuckKeys   = 16
		stuckPerKey = 25
		freeKeys    = 10
		freePerKey  = 20
	)
	// What the consumer may hold of one partition: full queues and one
	// message in the hands of each worker.
	room := cfg.Workers*cfg.QueueSize + cfg.Workers

	want := map[string]int{}
	var stuckRecords, freeRecords []*kgo.Record
	for seq := 1; seq <= stuckPerKey; seq++ {
		for k := range stuckKeys {
			key := fmt.Sprintf("stuck-%d", k)
			stuckRecords = append(stuckRecords, eventRecord(t, topic, stuck, item{key, seq}))
			want[key] = stuckPerKey
		}
	}
	for seq := 1; seq <= freePerKey; seq++ {
		for k := range freeKeys {
			key := fmt.Sprintf("free-%d", k)
			freeRecords = append(freeRecords, eventRecord(t, topic, free, item{key, seq}))
			want[key] = freePerKey
		}
	}
	if len(stuckRecords) < 10*room {
		t.Fatalf("the stuck partition has %d messages, the consumer has room for %d: too few to tell a bound from none", len(stuckRecords), room)
	}
	writer := newWriter(t)
	writer.write(ctx, t, stuckRecords...)

	order := newOrderCheck(len(stuckRecords) + len(freeRecords))
	release := make(chan struct{})
	consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		order.start(i)
		if strings.HasPrefix(i.key, "stuck-") {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		order.finish(i)
		return nil
	})

	select {
	case paused := <-consumer.signals.paused:
		if paused.partition != stuck {
			t.Fatalf("partition %d was paused, want the partition whose handler stands, %d", paused.partition, stuck)
		}
	case <-time.After(waitTimeout):
		t.Fatalf("the reading of the partition was not stopped: the consumer holds %d of its messages and has room for %d",
			consumer.unfinished(t, topic, stuck), room)
	}
	held := consumer.unfinished(t, topic, stuck)
	if held > room {
		t.Errorf("the consumer holds %d messages of the paused partition, it has room for %d", held, room)
	}
	if held < cfg.QueueSize {
		t.Errorf("the consumer holds %d messages of the paused partition: no queue of %d is full", held, cfg.QueueSize)
	}

	// The consumer goes on reading: two hundred more turns of its loop, one
	// for each message of the other partition, and not one more message of
	// the paused one.
	writer.write(ctx, t, freeRecords...)
	for range freeRecords {
		if i := receive(t, order.processed, "the messages of the partition that is not paused"); !strings.HasPrefix(i.key, "free-") {
			t.Fatalf("%s was processed while its handler stands", i)
		}
	}
	if now := consumer.unfinished(t, topic, stuck); now != held {
		t.Errorf("the consumer held %d messages of the paused partition, now it holds %d: the partition is still read", held, now)
	}

	close(release)
	// The other partition may have been paused and resumed too, for a
	// moment, while its two hundred messages came at once.
	for {
		resumed := receive(t, consumer.signals.resumed, "the reading of the paused partition to be resumed")
		if resumed.partition == stuck {
			break
		}
	}
	for range stuckRecords {
		receive(t, order.processed, "the messages of the partition that was paused")
	}
	consumer.stop(t)
	order.check(t, want)
}
