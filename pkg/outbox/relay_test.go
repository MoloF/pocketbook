package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

func TestRelayConfig(t *testing.T) {
	tests := []struct {
		name string
		// change breaks one rule of the defaults; nil keeps them.
		change func(cfg *outbox.RelayConfig)
		// wantError is part of the error; empty for a valid configuration.
		wantError string
	}{
		{name: "the defaults"},
		{name: "no batch", change: func(cfg *outbox.RelayConfig) { cfg.BatchSize = 0 }, wantError: "batch size"},
		{name: "no idle delay", change: func(cfg *outbox.RelayConfig) { cfg.IdleDelay = 0 }, wantError: "idle delay"},
		{name: "no iteration timeout", change: func(cfg *outbox.RelayConfig) { cfg.IterationTimeout = 0 }, wantError: "iteration timeout"},
		{
			name:      "a lease that runs out with the iteration",
			change:    func(cfg *outbox.RelayConfig) { cfg.LeaseTTL = cfg.IterationTimeout },
			wantError: "lease TTL",
		},
		{
			// The mark has two seconds after the turn, and the lease must
			// outlast them too.
			name:      "a lease that runs out with the mark",
			change:    func(cfg *outbox.RelayConfig) { cfg.LeaseTTL = cfg.IterationTimeout + 2*time.Second },
			wantError: "lease TTL",
		},
		{
			name:   "a lease a moment longer than the iteration and the mark",
			change: func(cfg *outbox.RelayConfig) { cfg.LeaseTTL = cfg.IterationTimeout + 2*time.Second + time.Nanosecond },
		},
		{name: "no retry delay", change: func(cfg *outbox.RelayConfig) { cfg.RetryMinDelay = 0 }, wantError: "retry min delay"},
		{
			name:      "the longest retry delay below the shortest",
			change:    func(cfg *outbox.RelayConfig) { cfg.RetryMaxDelay = cfg.RetryMinDelay - 1 },
			wantError: "retry max delay",
		},
		{name: "a negative jitter", change: func(cfg *outbox.RelayConfig) { cfg.RetryJitter = -0.1 }, wantError: "retry jitter"},
		{name: "a jitter of the whole pause", change: func(cfg *outbox.RelayConfig) { cfg.RetryJitter = 1 }, wantError: "retry jitter"},
		{name: "no retention", change: func(cfg *outbox.RelayConfig) { cfg.Retention = 0 }, wantError: "retention"},
		{name: "no cleanup interval", change: func(cfg *outbox.RelayConfig) { cfg.CleanupInterval = 0 }, wantError: "cleanup interval"},
		{name: "no cleanup batch", change: func(cfg *outbox.RelayConfig) { cfg.CleanupBatchSize = 0 }, wantError: "cleanup batch size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := outbox.DefaultRelayConfig()
			if tt.change != nil {
				tt.change(&cfg)
			}
			err := cfg.Validate()
			switch {
			case tt.wantError == "" && err != nil:
				t.Errorf("Validate = %v, want nil", err)
			case tt.wantError != "" && (err == nil || !strings.Contains(err.Error(), tt.wantError)):
				t.Errorf("Validate = %v, want an error about the %s", err, tt.wantError)
			}
			// No relay is built on an invalid configuration.
			if _, newErr := outbox.NewRelay(cfg, nil, nil, nil, nil); (newErr == nil) != (err == nil) {
				t.Errorf("NewRelay = %v, Validate = %v: want both to accept the configuration or both to refuse it", newErr, err)
			}
		})
	}
}

// scripted stands in for Kafka: sends numbered, from zero, in fail confirm
// nothing and return an error; the others confirm everything.
type scripted struct {
	fail []int

	mu    sync.Mutex
	calls int
}

func (p *scripted) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	call := p.calls
	p.calls++
	if slices.Contains(p.fail, call) {
		return 0, errors.New("the broker of the test is away")
	}
	return len(messages), nil
}

// The pause after a failed turn doubles from the shortest to the longest and
// starts over after a turn that succeeded. The test reads the pauses from
// the relay's log, not from the clock.
func TestRelay_retryPauseDoubles(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)

	cfg := relayConfig()
	cfg.RetryMinDelay = time.Millisecond
	cfg.RetryMaxDelay = 4 * time.Millisecond
	// No random share: the pauses are then exact.
	cfg.RetryJitter = 0
	// The first event meets five failed sends, the second one more.
	kafka := &scripted{fail: []int{0, 1, 2, 3, 4, 6}}
	log := &lockedBuffer{}
	startRelay(t, cfg, pool, kafka, log)

	add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(1))
	eventually(t, "the first event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 1
	})
	add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(2))
	eventually(t, "the second event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 2
	})

	var pauses []string
	for _, line := range logLines(t, log.String()) {
		if line["msg"] != "outbox relay iteration failed, it is tried again" {
			continue
		}
		if line["level"] != "WARN" {
			t.Errorf("a failed iteration is logged at the level %v, want WARN", line["level"])
		}
		pauses = append(pauses, line["retry_in"].(string))
	}
	want := []string{"1ms", "2ms", "4ms", "4ms", "4ms", "1ms"}
	if !slices.Equal(pauses, want) {
		t.Errorf("the pauses after the failed iterations: %v, want %v", pauses, want)
	}
}

// confirmsLate's first send returns only when its context is done, with the
// batch's first events confirmed and ctx's error for the rest: a send cut
// short by its turn's deadline or by the relay's stop, part of its batch
// written. Every later send confirms its whole batch.
type confirmsLate struct {
	confirmFirst int
	// called is closed when the first send has started.
	called chan struct{}

	mu    sync.Mutex
	calls [][]kafkax.Message
}

func (p *confirmsLate) Send(ctx context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	call := len(p.calls)
	p.calls = append(p.calls, slices.Clone(messages))
	p.mu.Unlock()

	if call == 0 {
		close(p.called)
		<-ctx.Done()
		return p.confirmFirst, ctx.Err()
	}
	return len(messages), nil
}

// given counts, by event_id, how often the producer was handed each event.
func (p *confirmsLate) given(t *testing.T) map[string]int {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	times := map[string]int{}
	for _, call := range p.calls {
		for _, id := range eventIDs(t, call) {
			times[id]++
		}
	}
	return times
}

// eventIDs returns the messages' event_ids, in order.
func eventIDs(t *testing.T, messages []kafkax.Message) []string {
	t.Helper()
	ids := make([]string, len(messages))
	for i, message := range messages {
		var envelope commonv1.Envelope
		if err := proto.Unmarshal(message.Payload, &envelope); err != nil {
			t.Fatalf("the payload of a message: %v", err)
		}
		ids[i] = envelope.GetEventId()
	}
	return ids
}

// What Kafka confirmed is marked sent even when the send used up its turn:
// the mark has its own time. Otherwise every later turn would resend the
// confirmed events for as long as the send keeps hitting its deadline.
func TestRelay_marksAfterSendTimeout(t *testing.T) {
	const (
		events    = 5
		confirmed = 3
	)

	t.Run("the send ran into the deadline of the iteration", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		// The events are made from the last down, so their ids fall as they
		// are written: a relay that sent by id would confirm the wrong ones.
		made := make([]outbox.Message, events+1)
		for n := events; n >= 1; n-- {
			made[n] = outboxtest.NewEvent(int64(n))
		}
		var written []string
		for n := 1; n <= events; n++ {
			message := made[n]
			written = append(written, message.GetEnvelope().GetEventId())
			add(ctx, t, pool, "outbox.test", "player-1", message)
		}

		// A second, not less: the turn must take the lease and read the
		// queue before the send hits the deadline. With a tenth of a second
		// a busy machine failed the turn before its send, and the relay
		// then came back with the head alone.
		cfg := relayConfig()
		cfg.IterationTimeout = time.Second
		cfg.LeaseTTL = 3100 * time.Millisecond
		kafka := &confirmsLate{confirmFirst: confirmed, called: make(chan struct{})}
		startRelay(t, cfg, pool, kafka, io.Discard)

		eventually(t, "every event to be marked sent", func() bool {
			return count(ctx, t, pool, "status = 'pending'") == 0
		})
		given := kafka.given(t)
		for n, id := range written {
			// The confirmed events went once; the two behind them, which the
			// first send did not confirm, went again.
			want := 1
			if n >= confirmed {
				want = 2
			}
			if given[id] != want {
				t.Errorf("event %d was handed to the producer %d times, want %d", n+1, given[id], want)
			}
		}
	})

	t.Run("the relay was stopped during the send", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		for n := 1; n <= events; n++ {
			add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(int64(n)))
		}

		kafka := &confirmsLate{confirmFirst: confirmed, called: make(chan struct{})}
		relay := startRelay(t, relayConfig(), pool, kafka, io.Discard)
		receive(t, kafka.called, "the relay to start its send")
		relay.stop(t)

		if got := count(ctx, t, pool, "status = 'sent' AND published_at IS NOT NULL"); got != confirmed {
			t.Errorf("%d events are marked sent after the stop, want the %d Kafka had confirmed", got, confirmed)
		}
		if got := count(ctx, t, pool, "status = 'pending'"); got != events-confirmed {
			t.Errorf("%d events are pending after the stop, want the %d that were not confirmed", got, events-confirmed)
		}
	})
}

// refusesTopic fails, confirming nothing, every batch whose head goes to one
// topic, for as long as the test says. It counts how often it was handed
// each event: in Kafka the events behind such a head lie in other
// partitions and get written all the same.
type refusesTopic struct {
	topic string
	// reached is closed after reachedAfter refused sends.
	reachedAfter int
	reached      chan struct{}

	mu      sync.Mutex
	refuses bool
	refused int
	given   map[string]int
}

func (p *refusesTopic) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, message := range messages {
		var envelope commonv1.Envelope
		if err := proto.Unmarshal(message.Payload, &envelope); err != nil {
			return 0, err
		}
		p.given[envelope.GetEventId()]++
	}
	if p.refuses && messages[0].Topic == p.topic {
		p.refused++
		if p.refused == p.reachedAfter {
			close(p.reached)
		}
		return 0, errors.New("the topic of the test is away")
	}
	return len(messages), nil
}

// An event that cannot be sent blocks the head of the queue, and the relay
// keeps retrying it alone: the events behind it, handed to Kafka with the
// first attempt, are not handed over again at every attempt.
func TestRelay_failedHeadAlone(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	const (
		away     = "outbox.test.away"
		tail     = 5
		attempts = 6
	)

	// The head is made after the events behind it, so its id is the newest
	// and a relay that sent by id would come to it last.
	var behind []outbox.Message
	for n := 1; n <= tail; n++ {
		behind = append(behind, outboxtest.NewEvent(int64(n)))
	}
	head := outboxtest.NewEvent(1)
	headID := head.GetEnvelope().GetEventId()
	add(ctx, t, pool, away, "player-1", head)
	var tailIDs []string
	for _, message := range behind {
		tailIDs = append(tailIDs, message.GetEnvelope().GetEventId())
		add(ctx, t, pool, "outbox.test", "player-2", message)
	}

	kafka := &refusesTopic{
		topic: away, refuses: true, given: map[string]int{},
		reachedAfter: attempts, reached: make(chan struct{}),
	}
	startRelay(t, relayConfig(), pool, kafka, io.Discard)
	receive(t, kafka.reached, "the relay to try the head again and again")

	kafka.mu.Lock()
	if kafka.given[headID] < attempts {
		t.Errorf("the head was handed to the producer %d times in %d failed sends", kafka.given[headID], attempts)
	}
	for n, id := range tailIDs {
		if kafka.given[id] > 1 {
			t.Errorf("event %d behind the head was handed to the producer %d times while the head failed, want once at the most",
				n+1, kafka.given[id])
		}
	}
	// The topic is back.
	kafka.refuses = false
	kafka.mu.Unlock()

	if got := count(ctx, t, pool, "status = 'pending'"); got != tail+1 {
		t.Errorf("%d events were pending while the head failed, want all %d: nothing behind a head that is not sent is marked", got, tail+1)
	}
	eventually(t, "every event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == tail+1
	})
	kafka.mu.Lock()
	defer kafka.mu.Unlock()
	for n, id := range tailIDs {
		// Once with the first attempt at the head, once after the head.
		if kafka.given[id] != 2 {
			t.Errorf("event %d behind the head was handed to the producer %d times in all, want 2", n+1, kafka.given[id])
		}
	}
}

// hangs is a producer whose send ignores its context and returns only when
// the test ends.
type hangs struct {
	called chan struct{}
	once   sync.Once
	end    chan struct{}
}

func (p *hangs) Send(context.Context, []kafkax.Message) (int, error) {
	p.once.Do(func() { close(p.called) })
	<-p.end
	return 0, errors.New("the send of the test hung")
}

// What a turn's timeout does not stop, the watchdog reports: one error line
// naming the loop, and a stall in watchdog_stalls_total.
func TestRelay_watchdogSeesHungTurn(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(1))

	log := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(log, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.WatchdogConfig{Grace: 50 * time.Millisecond, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	cfg := relayConfig()
	cfg.IterationTimeout = 50 * time.Millisecond
	cfg.LeaseTTL = 3 * time.Second
	kafka := &hangs{called: make(chan struct{}), end: make(chan struct{})}
	relay, err := outbox.NewRelay(cfg, pool, kafka, slog.New(slog.NewJSONHandler(io.Discard, nil)), watchdog)
	if err != nil {
		t.Fatal(err)
	}
	relayCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.Run(relayCtx)
	}()
	t.Cleanup(func() {
		cancel()
		close(kafka.end)
		receive(t, done, "the relay to stop")
	})

	receive(t, kafka.called, "the relay to start its send")
	eventually(t, "the watchdog to report the iteration", func() bool { return log.String() != "" })

	lines := logLines(t, log.String())
	if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["loop"] != "outbox-relay" {
		t.Errorf("the watchdog wrote %v, want one ERROR line of the loop outbox-relay", lines)
	}
}

// A relay runs in every service instance and mostly has nothing to send, so
// it must not write the database every turn: the holder extends its lease
// only when it is about to get too short for a turn, and a waiting relay
// only reads it. The test counts the statements that take or extend the
// lease, changed or not, over a second of more than a hundred turns each.
func TestRelay_idleRarelyWritesLease(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)

	// A statement-level trigger fires for every INSERT into the lease
	// table, even one that met another holder's row and changed nothing.
	for _, statement := range []string{
		`CREATE TABLE lease_statements (at timestamptz NOT NULL DEFAULT now())`,
		`CREATE FUNCTION note_lease_statement() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN INSERT INTO lease_statements DEFAULT VALUES; RETURN NULL; END $$`,
		`CREATE TRIGGER note_lease_statement AFTER INSERT ON outbox_relay_lease
			FOR EACH STATEMENT EXECUTE FUNCTION note_lease_statement()`,
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	statements := func() int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM lease_statements`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// A turn every 5 ms, a lease of 15 s that is extended when less than
	// 12 s of it are left: three seconds after it was taken.
	const watched = time.Second
	cfg := relayConfig()

	holder := startRelay(t, cfg, pool, &scripted{}, io.Discard)
	eventually(t, "the first relay to take the lease", func() bool { return statements() == 1 })
	time.Sleep(watched)
	if got := statements() - 1; got > 1 {
		t.Errorf("the relay that holds the lease wrote it %d times in %s with nothing to send, want once at the most", got, watched)
	}

	before := statements()
	startRelay(t, cfg, pool, &scripted{}, io.Discard)
	time.Sleep(watched)
	if got := statements() - before; got > 1 {
		t.Errorf("with a second relay waiting for it, the lease was written %d times in %s, want once at the most: a relay that waits only reads",
			got, watched)
	}

	// Both relays were working all along, not stuck: the holder sends an
	// event, and once it stops the other takes the lease and sends the
	// next.
	add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(1))
	eventually(t, "the holder to send an event", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 1
	})
	holder.stop(t)
	add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(2))
	eventually(t, "the relay that waited to take over and send", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 2
	})
}

// timed confirms every batch and notes when each send came. Its first send
// runs first, on the relay's goroutine, before returning.
type timed struct {
	first func()

	mu    sync.Mutex
	sends []time.Time
}

func (p *timed) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	call := len(p.sends)
	p.sends = append(p.sends, time.Now())
	p.mu.Unlock()
	if call == 0 && p.first != nil {
		p.first()
	}
	return len(messages), nil
}

func (p *timed) times() []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sends)
}

// IdleDelay is the pause on an empty queue and nothing else: an event
// written while a batch is being sent does not wait it out.
func TestRelay_pausesOnEmptyQueue(t *testing.T) {
	// The batch is three events of ten: short, not empty. The fourth event
	// is written during that send, so it is queued when the turn ends.
	t.Run("after a batch that came back short the next turn follows at once", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		for n := 1; n <= 3; n++ {
			add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(int64(n)))
		}

		cfg := relayConfig()
		cfg.BatchSize = 10
		cfg.IdleDelay = time.Hour
		// Written on the relay's goroutine, which must not fail the test
		// itself: the error is checked below.
		var written error
		kafka := &timed{first: func() {
			written = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				return outbox.Add(ctx, tx, outbox.Event{Topic: "outbox.test", Key: "player-1", Message: outboxtest.NewEvent(4)})
			})
		}}
		startRelay(t, cfg, pool, kafka, io.Discard)

		// With an hour between turns, only a turn that follows the short
		// batch at once sends the fourth event in time.
		eventually(t, "the event written during the first send to be marked sent", func() bool {
			return count(ctx, t, pool, "status = 'sent'") == 4
		})
		if written != nil {
			t.Fatalf("write the fourth event: %v", written)
		}
		if sends := kafka.times(); len(sends) != 2 {
			t.Errorf("the relay sent %d batches, want 2: the three events it found and the one written meanwhile", len(sends))
		}
	})

	// The event must appear after the relay found its queue empty and
	// before it looks again. Between turns the relay runs its cleanup, a
	// DELETE, and a trigger on it puts back an event taken out of the queue
	// by its status, the way an operator takes one out.
	t.Run("after a turn that found the queue empty the relay waits its idle delay", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(1))
		for _, statement := range []string{
			`UPDATE outbox_events SET status = 'failed'`,
			`CREATE FUNCTION put_back() RETURNS trigger LANGUAGE plpgsql AS
				$$ BEGIN UPDATE outbox_events SET status = 'pending' WHERE status = 'failed'; RETURN NULL; END $$`,
			// A statement-level trigger fires whether or not a row was
			// deleted.
			`CREATE TRIGGER put_back AFTER DELETE ON outbox_events
				FOR EACH STATEMENT EXECUTE FUNCTION put_back()`,
		} {
			if _, err := pool.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}

		cfg := relayConfig()
		cfg.IdleDelay = time.Second
		// One cleanup pass: the one after the first turn.
		cfg.CleanupInterval = time.Hour
		kafka := &timed{}
		started := time.Now()
		startRelay(t, cfg, pool, kafka, io.Discard)

		eventually(t, "the event to be marked sent", func() bool {
			return count(ctx, t, pool, "status = 'sent'") == 1
		})
		sends := kafka.times()
		if len(sends) != 1 {
			t.Fatalf("the relay sent %d batches, want the 1 event", len(sends))
		}
		// The first turn found nothing, and the event was queued before the
		// pause began. A sleep is never shorter than asked.
		if after := sends[0].Sub(started); after < cfg.IdleDelay {
			t.Errorf("the relay sent the event %s after its start, want it to wait its idle delay of %s after the turn that found nothing",
				after, cfg.IdleDelay)
		}
	})
}

// A full batch means there may be more, so the next turn follows at once.
func TestRelay_fullBatchNoPause(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	for n := 1; n <= 4; n++ {
		add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(int64(n)))
	}

	cfg := relayConfig()
	cfg.BatchSize = 2
	cfg.IdleDelay = time.Hour
	kafka := &timed{}
	startRelay(t, cfg, pool, kafka, io.Discard)

	// With an hour between turns, only back-to-back turns send both batches
	// in time.
	eventually(t, "both full batches to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'sent'") == 4
	})
	if sends := kafka.times(); len(sends) != 2 {
		t.Errorf("the relay sent %d batches, want the 2 full ones", len(sends))
	}
}

// A stopped relay gives its lease up, so the next one need not wait for it
// to expire.
func TestRelay_stopReleasesLease(t *testing.T) {
	ctx := testContext(t)
	pool := newPool(t)
	leases := func() int {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_relay_lease`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	relay := startRelay(t, relayConfig(), pool, &scripted{}, io.Discard)
	eventually(t, "the relay to take the lease", func() bool { return leases() == 1 })

	relay.stop(t)
	if got := leases(); got != 0 {
		t.Errorf("%d rows in the lease table after the relay stopped, want 0: it gives the lease up", got)
	}
}

// logLines decodes a logger's JSON lines.
func logLines(t *testing.T, log string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for text := range strings.Lines(log) {
		var line map[string]any
		if err := json.Unmarshal([]byte(text), &line); err != nil {
			t.Fatalf("log line %q is not a JSON object: %v", text, err)
		}
		lines = append(lines, line)
	}
	return lines
}

// A queue that cannot be read is missing from the scrape, since a zero
// would say nothing waits, and the relay logs one error line about it.
func TestCollectors_databaseAway(t *testing.T) {
	ctx := testContext(t)

	// An address nobody listens on: the listener closes at once.
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	// A pool connects only when asked for a connection.
	pool, err := pgxpool.New(ctx, "postgres://wallet:password-of-the-test@"+address+"/pocketbook?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	log := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(log, nil))
	watchdog, err := obs.NewWatchdog(logger, obs.WatchdogConfig{Grace: time.Second, DumpDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(relayConfig(), pool, &scripted{}, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(relay.Collectors()...)

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("the scrape failed with %v, want it to succeed without the metrics of the queue", err)
	}
	if len(families) != 0 {
		t.Errorf("the scrape serves %v with the database away, want no metric of the queue", families)
	}
	lines := logLines(t, log.String())
	if len(lines) != 1 || lines[0]["level"] != "ERROR" {
		t.Errorf("the log holds %v, want one ERROR line about the queue that was not read", lines)
	}
	if strings.Contains(log.String(), "password-of-the-test") {
		t.Errorf("the log shows the password of the connection string:\n%s", log.String())
	}
}
