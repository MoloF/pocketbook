package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

var errInjected = errors.New("the test broke this send")

// unreliable passes a relay's batches on to Kafka and breaks some sends on
// the way. A send's number alone decides whether and how it breaks, so the
// faults are the same in every run.
type unreliable struct {
	kafka *kafkax.Producer
	// stallAt numbers, from zero, the send that holds its batch until the
	// test lets it go: long enough for the relay to lose its lease to the
	// other one.
	stallAt int
	// stalled is closed when that send arrives, released when the test lets
	// it go.
	stalled  chan struct{}
	released chan struct{}
	letGo    sync.Once

	// calls counts the sends so far; only the relay's goroutine touches it.
	calls int
	// whole counts the sends that went through untouched.
	whole atomic.Int64
}

func newUnreliable(kafka *kafkax.Producer, stallAt int) *unreliable {
	return &unreliable{kafka: kafka, stallAt: stallAt, stalled: make(chan struct{}), released: make(chan struct{})}
}

// release lets the send that stands still go on.
func (p *unreliable) release() {
	p.letGo.Do(func() { close(p.released) })
}

func (p *unreliable) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	call := p.calls
	p.calls++
	half := len(messages) / 2

	switch {
	case call == p.stallAt:
		// The relay holds a batch while its lease runs out, and the other
		// relay takes over and sends that batch and more. Then this one
		// wakes and writes what it holds: copies of events behind later
		// events of their keys. Its turn's deadline has long passed, which
		// a send already on its way to the broker would not notice.
		close(p.stalled)
		<-p.released
		return p.kafka.Send(context.WithoutCancel(ctx), messages)

	case call%5 == 1:
		// Kafka has the whole batch, and the relay is told that only half
		// of it is confirmed: the other half is sent again.
		if confirmed, err := p.kafka.Send(ctx, messages); err != nil {
			return confirmed, err
		}
		return half, errInjected

	case call%5 == 3:
		// Kafka has the first half of the batch and nothing of the rest.
		if confirmed, err := p.kafka.Send(ctx, messages[:half]); err != nil {
			return confirmed, err
		}
		return half, errInjected

	case call%7 == 5:
		// Nothing is written.
		return 0, errInjected
	}

	confirmed, err := p.kafka.Send(ctx, messages)
	if err == nil {
		p.whole.Add(1)
	}
	return confirmed, err
}

// Two relays work on one table, sends fail whole and in part, and each relay
// in turn stalls until the other has taken over, then sends what it held.
// Kafka gets copies, but each event's first copy comes after the first
// copies of all earlier events of its key, and no event is missing.
func TestRelay_orderWithinKey(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	const (
		writers       = 4
		keysPerWriter = 5
		perKey        = 200
		keys          = writers * keysPerWriter
		// stallAt lets a relay make several sends, broken ones among them,
		// before it stalls. The send before it goes through, so the stalled
		// batch is a whole one, not the head a relay reads after a failure.
		stallAt = 8
	)
	topic := theStand.NewTopic(ctx, t, 3)

	// The lease is as short as the configuration allows, a little longer
	// than a turn plus the mark's two seconds, so a stalled relay loses it
	// within the test. A turn that overruns on a slow machine fails and is
	// retried: that makes copies and breaks nothing the test checks.
	cfg := relayConfig()
	cfg.IterationTimeout = time.Second
	cfg.LeaseTTL = 3100 * time.Millisecond
	a := newUnreliable(newProducer(t), stallAt)
	b := newUnreliable(newProducer(t), stallAt)
	relayA := startRelay(t, cfg, pool, a, io.Discard)
	relayB := startRelay(t, cfg, pool, b, io.Discard)
	// A relay still stalled when the test ends is let go, so it can stop.
	t.Cleanup(func() {
		a.release()
		b.release()
	})

	// A key belongs to one writer, which commits one transaction after
	// another: a key's events are written in number order, the caller's
	// side of the contract.
	written := make(chan error, writers)
	for w := range writers {
		go func() {
			written <- writeEvents(ctx, pool, topic, w, keysPerWriter, perKey)
		}()
	}

	// The lease holder stalls first. The other relay takes the expired
	// lease and sends on from the head of the queue, the stalled batch
	// included; then the first is let go and writes that batch behind it.
	var first, second *unreliable
	select {
	case <-a.stalled:
		first, second = a, b
	case <-b.stalled:
		first, second = b, a
	case <-time.After(waitTimeout):
		t.Fatalf("waited %s for a relay to make its first %d sends", waitTimeout, stallAt)
	}
	eventually(t, "the second relay to take over and send", func() bool { return second.whole.Load() >= 2 })
	first.release()

	// And the other way round.
	receive(t, second.stalled, "the second relay to reach its stall")
	sentByFirst := first.whole.Load()
	eventually(t, "the first relay to take over again and send", func() bool { return first.whole.Load() >= sentByFirst+2 })
	second.release()

	for range writers {
		succeeded(t, written, "the writers to finish")
	}
	eventually(t, "every event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'pending'") == 0
	})
	relayA.stop(t)
	relayB.stop(t)

	// last is the latest event number seen per key.
	last := map[string]int64{}
	copies := 0
	for _, record := range readTopic(ctx, t, topic) {
		var envelope commonv1.Envelope
		if err := proto.Unmarshal(record.Value, &envelope); err != nil {
			t.Fatalf("partition %d, offset %d: %v", record.Partition, record.Offset, err)
		}
		key, n := string(record.Key), envelope.GetEntityVersion()
		switch {
		case n <= last[key]:
			copies++
		case n == last[key]+1:
			last[key] = n
		default:
			t.Fatalf("key %s: event %d arrived when the last one before it was %d (partition %d, offset %d): an event was overtaken or lost",
				key, n, last[key], record.Partition, record.Offset)
		}
	}
	if len(last) != keys {
		t.Errorf("events of %d keys arrived, want %d", len(last), keys)
	}
	for key, n := range last {
		if n != perKey {
			t.Errorf("key %s: the events up to %d arrived, want all %d", key, n, perKey)
		}
	}
	if copies == 0 {
		t.Error("no event arrived twice: the test did not make two relays send the same events")
	}
}

// writeEvents writes a writer's keys: number 1 of every key in one
// transaction, number 2 in the next, and so on. The events are made from
// the last number down, so a key's ids fall as its numbers grow: a relay
// that sent by id would send every key backwards.
func writeEvents(ctx context.Context, pool *pgxpool.Pool, topic string, writer, keys, perKey int) error {
	made := make([][]outbox.Message, perKey+1)
	for n := perKey; n >= 1; n-- {
		for range keys {
			made[n] = append(made[n], outboxtest.NewEvent(int64(n)))
		}
	}
	for n := 1; n <= perKey; n++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		for k := range keys {
			event := outbox.Event{
				Topic:   topic,
				Key:     fmt.Sprintf("player-%d-%d", writer, k),
				Message: made[n][k],
			}
			if err := outbox.Add(ctx, tx, event); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// toChannel stands in for Kafka and hands the test every message it
// confirms, in order.
type toChannel chan kafkax.Message

func (p toChannel) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	for _, message := range messages {
		p <- message
	}
	return len(messages), nil
}

// The relay sends in seq order, and seq is taken at the insert, not at the
// commit: two transactions that write events of one key keep the two orders
// the same only under a shared row lock. Without it the one that wrote
// second can commit first, and its event leaves first.
func TestAdd_orderNeedsCallerLock(t *testing.T) {
	tests := []struct {
		name string
		// lock: both transactions lock the entity's row before writing.
		lock bool
		// wantSent is the order Kafka gets the events in, by number: the
		// first transaction writes number 1, the second number 2.
		wantSent []int64
	}{
		{
			name:     "under one row lock the events leave in the order of the changes",
			lock:     true,
			wantSent: []int64{1, 2},
		},
		{
			name:     "without a common lock the event that commits first leaves first, whatever its seq",
			lock:     false,
			wantSent: []int64{2, 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			pool := newPool(t)
			if sent := overlappingWrites(ctx, t, pool, tt.lock); !slices.Equal(sent, tt.wantSent) {
				t.Errorf("Kafka got the events %v, want %v", sent, tt.wantSent)
			}
			// The first transaction wrote first both times: by seq its event
			// is the earlier one, whichever was sent first.
			if bySeq := versionsBySeq(ctx, t, pool); !slices.Equal(bySeq, []int64{1, 2}) {
				t.Errorf("the events in the order of seq: %v, want [1 2]", bySeq)
			}
		})
	}
}

// overlappingWrites runs a relay and two transactions that each write an
// event of one entity: the first writes event 1 and stays open while the
// second writes event 2 and commits, then the first commits. It returns
// the events' numbers in the order Kafka got them.
func overlappingWrites(ctx context.Context, t *testing.T, pool *pgxpool.Pool, lock bool) []int64 {
	t.Helper()
	// The row a service would lock: the entity the events are about.
	for _, statement := range []string{
		`CREATE TABLE entities (key text PRIMARY KEY)`,
		`INSERT INTO entities (key) VALUES ('player-1')`,
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	kafka := make(toChannel, 2)
	startRelay(t, relayConfig(), pool, kafka, io.Discard)

	first, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback(ctx) }()
	if err := addEntityEvent(ctx, first, lock, 1); err != nil {
		t.Fatal(err)
	}

	secondDone := make(chan error, 1)
	go func() { secondDone <- commitEntityEvent(ctx, pool, lock, 2) }()

	var sent []int64
	if lock {
		// The second transaction waits for the row with its event not yet
		// written, so it gets its seq after the first one commits.
		waitForLockWaiter(ctx, t, pool)
	} else {
		// Nothing holds the second transaction back: it commits while the
		// first is open, and the relay sends its event, unaware that an
		// event with a smaller seq is still to come.
		succeeded(t, secondDone, "the second transaction to commit")
		secondDone = nil
		sent = append(sent, versionOf(t, receive(t, kafka, "the relay to send the committed event")))
	}

	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if secondDone != nil {
		succeeded(t, secondDone, "the second transaction to commit")
	}
	for len(sent) < 2 {
		sent = append(sent, versionOf(t, receive(t, kafka, "the relay to send the events")))
	}
	return sent
}

// addEntityEvent writes event n of the entity in tx, first locking the
// entity's row when lock is set.
func addEntityEvent(ctx context.Context, tx pgx.Tx, lock bool, n int64) error {
	if lock {
		if _, err := tx.Exec(ctx, `SELECT FROM entities WHERE key = 'player-1' FOR UPDATE`); err != nil {
			return err
		}
	}
	return outbox.Add(ctx, tx, outbox.Event{Topic: "entities", Key: "player-1", Message: outboxtest.NewEvent(n)})
}

// commitEntityEvent writes event n of the entity in a transaction of its own
// and commits it.
func commitEntityEvent(ctx context.Context, pool *pgxpool.Pool, lock bool, n int64) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := addEntityEvent(ctx, tx, lock, n); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// waitForLockWaiter returns once a session of the test's database waits for
// a lock: only the database knows.
func waitForLockWaiter(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	eventually(t, "the second transaction to wait for the row lock", func() bool {
		var waiting int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`,
		).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		return waiting > 0
	})
}

// versionOf returns the number a test gave the message's event.
func versionOf(t *testing.T, message kafkax.Message) int64 {
	t.Helper()
	var envelope commonv1.Envelope
	if err := proto.Unmarshal(message.Payload, &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.GetEntityVersion()
}

// versionsBySeq returns the outbox events' numbers in seq order.
func versionsBySeq(ctx context.Context, t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT payload FROM outbox_events ORDER BY seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var versions []int64
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		versions = append(versions, versionOf(t, kafkax.Message{Payload: payload}))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return versions
}
