package kafkax

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// seen collects what one consumer's handler has processed.
type seen struct {
	mu sync.Mutex
	// order is when each message was processed, the last time if more than
	// once, as the test's event number.
	order map[item]int64

	// processed gets every processed message.
	processed chan item
}

func newSeen(messages int) *seen {
	return &seen{order: map[item]int64{}, processed: make(chan item, messages)}
}

func (s *seen) note(i item) {
	s.mu.Lock()
	s.order[i] = eventOrder.Add(1)
	s.mu.Unlock()
	s.processed <- i
}

func (s *seen) orderOf(i item) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	order, found := s.order[i]
	return order, found
}

// waitFor receives processed messages until every one of want has come.
func (s *seen) waitFor(t *testing.T, want []item, what string) {
	t.Helper()
	missing := map[item]bool{}
	for _, i := range want {
		missing[i] = true
	}
	for len(missing) > 0 {
		left := make([]item, 0, len(missing))
		for i := range missing {
			left = append(left, i)
		}
		delete(missing, receive(t, s.processed, fmt.Sprintf("%s; not processed yet: %s", what, describe(left))))
	}
}

// log is one partition's messages in the order written: a message's offset
// is its place here.
type log []item

// behind returns the message at offset held and the messages that cannot be
// processed while it is handled: the same worker's later ones, which wait in
// its queue.
func (l log) behind(held int, workers int) []item {
	worker := workerOf([]byte(l[held].key), workers)
	blocked := []item{l[held]}
	for _, i := range l[held+1:] {
		if workerOf([]byte(i.key), workers) == worker {
			blocked = append(blocked, i)
		}
	}
	return blocked
}

// without returns the messages of l that are not in blocked.
func (l log) without(blocked []item) []item {
	skip := map[item]bool{}
	for _, i := range blocked {
		skip[i] = true
	}
	var rest []item
	for _, i := range l {
		if !skip[i] {
			rest = append(rest, i)
		}
	}
	return rest
}

// A stop and a rebalance lose no message.
//
// In both cases a message is being handled, and unfinished, at the moment
// its partition is given up, while later messages of the partition, those of
// other workers, are already processed. The offset committed then is the
// unfinished message's, so the partition's next reader starts with it. A
// commit of the last processed offset would pass the unfinished message, and
// nobody would ever read it again.
func TestConsumer_stopAndRebalance(t *testing.T) {
	t.Run("stop in the middle of the stream", stopMidStream)
	t.Run("a second consumer joins the group", secondConsumerJoins)
}

func stopMidStream(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, 1)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = testTimeout // the held message is not cut off

	const (
		keys   = 12
		perKey = 10
		// The message that is being handled when the consumer stops.
		heldOffset = 4
	)
	var written log
	var records []*kgo.Record
	for seq := 1; seq <= perKey; seq++ {
		for k := range keys {
			i := item{fmt.Sprintf("player-%d", k), seq}
			written = append(written, i)
			records = append(records, eventRecord(t, topic, 0, i))
		}
	}
	newWriter(t).write(ctx, t, records...)
	held := written[heldOffset]
	blocked := written.behind(heldOffset, cfg.Workers)

	// The first run: the handler never finishes the held message.
	first := newSeen(len(written))
	consumer := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		if i == held {
			<-ctx.Done()
			return ctx.Err()
		}
		first.note(i)
		return nil
	})
	first.waitFor(t, written.without(blocked), "before the stop")
	consumer.stop(t)

	if len(consumer.consumer.partitions) != 0 {
		t.Errorf("the stopped consumer still holds %d partitions", len(consumer.consumer.partitions))
	}
	for _, i := range blocked {
		if _, processed := first.orderOf(i); processed {
			t.Errorf("%s was processed before the stop: it lies behind the message that was being handled", i)
		}
	}
	committed, found := committedOffset(ctx, t, cfg.Group, topic, 0)
	if !found || committed != heldOffset {
		t.Fatalf("the committed offset after the stop is %d (committed at all: %t), want %d: the offset of the message that was not finished",
			committed, found, heldOffset)
	}

	restartFinishes(ctx, t, cfg, topic, written, heldOffset)
}

// restartFinishes starts a new consumer of the stopped one's group, whose
// handler finishes everything: it reads the partition from heldOffset to
// its end, and nothing before.
func restartFinishes(ctx context.Context, t *testing.T, cfg ConsumerConfig, topic string, written log, heldOffset int) {
	t.Helper()
	second := newSeen(len(written))
	restarted := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
		second.note(itemOf(e))
		return nil
	})
	// Everything from the committed offset on comes again: what was not
	// processed, and also what was, a second time.
	second.waitFor(t, written[heldOffset:], "after the restart")
	restarted.stop(t)

	for _, i := range written[:heldOffset] {
		if _, again := second.orderOf(i); again {
			t.Errorf("%s was processed again after the restart: it lies before the committed offset", i)
		}
	}
	if committed, _ := committedOffset(ctx, t, cfg.Group, topic, 0); committed != int64(len(written)) {
		t.Errorf("the committed offset in the end is %d, want %d: the end of the partition", committed, len(written))
	}
}

// The rebalance case's partitions and the offset of the message the first
// consumer holds in each of them when the second one joins.
const (
	joinPartitions = 4
	joinHeldOffset = 2
)

func secondConsumerJoins(t *testing.T) {
	ctx := testContext(t)
	topic := theStand.NewTopic(ctx, t, joinPartitions)
	cfg := testConfig(t, topic)
	cfg.HandlerTimeout = testTimeout // the held messages are not cut off

	written, records := writeJoinLogs(ctx, t, topic)
	held := map[item]bool{}
	var beforeTheJoin []item
	blocked := map[int32][]item{}
	for partition, l := range written {
		held[l[joinHeldOffset]] = true
		blocked[partition] = l.behind(joinHeldOffset, cfg.Workers)
		beforeTheJoin = append(beforeTheJoin, l.without(blocked[partition])...)
	}

	// The first consumer holds one message of every partition until the
	// test lets it go, or until the partition is taken away.
	first := newSeen(records)
	release := make(chan struct{})
	consumerA := start(t, cfg, func(ctx context.Context, e *wrapperspb.StringValue) error {
		i := itemOf(e)
		if held[i] {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		first.note(i)
		return nil
	})
	for range joinPartitions {
		receive(t, consumerA.signals.assigned, "the first consumer to get the partitions")
	}
	first.waitFor(t, beforeTheJoin, "before the second consumer joins")

	// The second consumer of the same group: the group takes two partitions
	// from the first one and gives them to it.
	second := newSeen(2 * records)
	consumerB := start(t, cfg, func(_ context.Context, e *wrapperspb.StringValue) error {
		second.note(itemOf(e))
		return nil
	})
	revokedAt := waitForHandOver(t, consumerA, consumerB)

	// The second consumer finishes what the first one left of the two
	// partitions; the first one, let go, finishes its own two.
	var leftToB, leftToA []item
	for partition, items := range blocked {
		if _, moved := revokedAt[partition]; moved {
			leftToB = append(leftToB, items...)
		} else {
			leftToA = append(leftToA, items...)
		}
	}
	second.waitFor(t, leftToB, "by the second consumer, after the rebalance")
	close(release)
	first.waitFor(t, leftToA, "by the first consumer, of the partitions it kept")
	consumerA.stop(t)
	consumerB.stop(t)

	checkHandedOver(t, written, revokedAt, first, second)
	for partition, l := range written {
		if committed, _ := committedOffset(ctx, t, cfg.Group, topic, partition); committed != int64(len(l)) {
			t.Errorf("the committed offset of partition %d in the end is %d, want %d: the end of the partition", partition, committed, len(l))
		}
	}
}

// writeJoinLogs writes the rebalance case's messages, mixed round by round
// over the partitions, and returns each partition's log and how many
// messages there are.
func writeJoinLogs(ctx context.Context, t *testing.T, topic string) (map[int32]log, int) {
	t.Helper()
	const (
		keys   = 6 // of one partition
		perKey = 5
	)
	written := map[int32]log{}
	var records []*kgo.Record
	for seq := 1; seq <= perKey; seq++ {
		for partition := range int32(joinPartitions) {
			for k := range keys {
				i := item{fmt.Sprintf("p%d-player-%d", partition, k), seq}
				written[partition] = append(written[partition], i)
				records = append(records, eventRecord(t, topic, partition, i))
			}
		}
	}
	newWriter(t).write(ctx, t, records...)
	return written, len(records)
}

// waitForHandOver waits until consumer A has given up half the partitions
// and B has got them, each only after A gave it up, and returns when A gave
// up each, as an event order.
func waitForHandOver(t *testing.T, consumerA, consumerB *running) map[int32]int64 {
	t.Helper()
	revokedAt := map[int32]int64{}
	for len(revokedAt) < joinPartitions/2 {
		revoked := receive(t, consumerA.signals.revoked, "the first consumer to give up two partitions")
		revokedAt[revoked.partition] = revoked.order
	}
	for range joinPartitions / 2 {
		assigned := receive(t, consumerB.signals.assigned, "the second consumer to get the two partitions")
		revoked, moved := revokedAt[assigned.partition]
		switch {
		case !moved:
			t.Errorf("the second consumer got partition %d, which the first one did not give up", assigned.partition)
		case assigned.order < revoked:
			t.Errorf("the second consumer got partition %d before the first one had given it up", assigned.partition)
		}
	}
	return revokedAt
}

// checkHandedOver checks the partitions that moved: the first consumer
// processed nothing of them after it gave them up, and the second one read
// nothing again that the first one had committed.
func checkHandedOver(t *testing.T, written map[int32]log, revokedAt map[int32]int64, first, second *seen) {
	t.Helper()
	for partition, revoked := range revokedAt {
		for offset, i := range written[partition] {
			if order, processed := first.orderOf(i); processed && order > revoked {
				t.Errorf("the first consumer processed %s after it had given up partition %d", i, partition)
			}
			if _, again := second.orderOf(i); again && offset < joinHeldOffset {
				t.Errorf("the second consumer processed %s again: it lies before the offset the first one committed", i)
			}
		}
	}
}
