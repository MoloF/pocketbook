package outbox_test

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxtest"
)

// noting stands in for Kafka: it confirms every batch and notes when each
// event, by its test number, was sent.
type noting struct {
	t *testing.T

	mu   sync.Mutex
	sent []sending
}

type sending struct {
	number int64
	at     time.Time
}

func (p *noting) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, message := range messages {
		p.sent = append(p.sent, sending{number: versionOf(p.t, message), at: now})
	}
	return len(messages), nil
}

func (p *noting) sendings() []sending {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sent)
}

// leaseHolder returns the lease's current holder.
func leaseHolder(ctx context.Context, t *testing.T, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	var holder uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT holder FROM outbox_relay_lease`).Scan(&holder); err != nil {
		t.Fatalf("read the holder of the lease: %v", err)
	}
	return holder
}

// The relay remembers when its lease ends and extends it only when too
// little is left. Over a lease as short as the configuration allows, two
// things must still hold: a working holder keeps the lease, so a waiting
// relay never sends however many lease lifetimes pass; and a holder that
// cannot extend stops sending before the database's clock expires the
// lease. A holder that never extended, or counted on its lease longer than
// the database gives it, would send beside the relay that took over.
func TestRelay_sendsOnlyUnderLease(t *testing.T) {
	// The lease lasts 2.5 s and is extended when less than a turn and its
	// mark, 2.1 s, is left: 0.4 s after it was taken or extended.
	leaseConfig := func() outbox.RelayConfig {
		cfg := relayConfig()
		cfg.IterationTimeout = 100 * time.Millisecond
		cfg.LeaseTTL = 2500 * time.Millisecond
		return cfg
	}
	const writeEvery = 50 * time.Millisecond

	// writeUntil writes an event every writeEvery until the given moment and
	// returns how many it wrote.
	writeUntil := func(ctx context.Context, t *testing.T, pool *pgxpool.Pool, from int64, until time.Time) int64 {
		t.Helper()
		ticker := time.NewTicker(writeEvery)
		defer ticker.Stop()
		n := from
		for time.Now().Before(until) {
			n++
			add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(n))
			<-ticker.C
		}
		return n - from
	}

	t.Run("a holder that works keeps the lease: the relay that waits never sends", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		cfg := leaseConfig()
		// A holder that stalls for longer than a turn and its mark rightly
		// loses its lease: 2.1 s above, which a starved CI runner can take
		// from a test. This half is about a working holder, so its turn is
		// longer: the lease is still extended every half second, and the
		// holder may stall for five before another relay takes over.
		cfg.IterationTimeout = 3 * time.Second
		cfg.LeaseTTL = 5500 * time.Millisecond

		first := &noting{t: t}
		startRelay(t, cfg, pool, first, io.Discard)
		eventually(t, "the first relay to take the lease", func() bool {
			var rows int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_relay_lease`).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			return rows == 1
		})
		holder := leaseHolder(ctx, t, pool)

		second := &noting{t: t}
		startRelay(t, cfg, pool, second, io.Discard)

		// Two lease lifetimes: without extensions the lease would have
		// expired, and been taken over, twice.
		written := writeUntil(ctx, t, pool, 0, time.Now().Add(2*cfg.LeaseTTL))
		eventually(t, "every event to be marked sent", func() bool {
			return count(ctx, t, pool, "status = 'pending'") == 0
		})

		if now := leaseHolder(ctx, t, pool); now != holder {
			t.Errorf("the lease went from the relay %s to the relay %s while its holder was at work", holder, now)
		}
		if sent := second.sendings(); len(sent) != 0 {
			t.Errorf("the relay that waited for the lease sent %d events, the first at %s: only the holder sends while it works",
				len(sent), sent[0].at.Format("15:04:05.000"))
		}
		// Each event once, in write order: no event was sent by two relays.
		var numbers []int64
		for _, s := range first.sendings() {
			numbers = append(numbers, s.number)
		}
		want := make([]int64, written)
		for n := range want {
			want[n] = int64(n + 1)
		}
		if !slices.Equal(numbers, want) {
			t.Errorf("the holder sent the events %v, want each of the %d written once and in order", numbers, written)
		}
	})

	t.Run("a holder that cannot extend its lease stops sending before the lease runs out", func(t *testing.T) {
		ctx := testContext(t)
		pool := newPool(t)
		cfg := leaseConfig()

		holder := &noting{t: t}
		startRelay(t, cfg, pool, holder, io.Discard)
		// The relay holds the lease and sends.
		add(ctx, t, pool, "outbox.test", "player-1", outboxtest.NewEvent(1))
		eventually(t, "the holder to send its first event", func() bool { return len(holder.sendings()) == 1 })

		// From here on the database refuses every lease extension, as an
		// unreachable one would: the relay's current lease is its last.
		for _, statement := range []string{
			`CREATE FUNCTION refuse_lease_update() RETURNS trigger LANGUAGE plpgsql AS
				$$ BEGIN RAISE EXCEPTION 'the test refuses to extend the lease'; END $$`,
			`CREATE TRIGGER refuse_lease_update BEFORE UPDATE ON outbox_relay_lease
				FOR EACH ROW EXECUTE FUNCTION refuse_lease_update()`,
		} {
			if _, err := pool.Exec(ctx, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
		// How long the lease still lasts by the database's clock, taken after
		// the answer: by then the lease has certainly expired.
		var seconds float64
		err := pool.QueryRow(ctx, `SELECT extract(epoch FROM expires_at - now())::double precision FROM outbox_relay_lease`).Scan(&seconds)
		if err != nil {
			t.Fatal(err)
		}
		left := time.Duration(seconds * float64(time.Second))
		runsOut := time.Now().Add(left)
		if left <= 0 {
			t.Fatalf("the lease had run out when the test looked at it (%s left)", left)
		}

		// Events keep coming until well after the lease has run out.
		writeUntil(ctx, t, pool, 1, runsOut.Add(time.Second))

		sent := holder.sendings()
		last := sent[len(sent)-1]
		if !last.at.Before(runsOut) {
			t.Errorf("the relay sent event %d at %s, %s after its lease had run out at %s: another relay may hold the lease by then",
				last.number, last.at.Format("15:04:05.000"), last.at.Sub(runsOut), runsOut.Format("15:04:05.000"))
		}
		// It stopped for want of a lease it could extend, not for want of
		// events.
		if pending := count(ctx, t, pool, "status = 'pending'"); pending == 0 {
			t.Errorf("no event is left pending: the relay went on sending without a lease it could extend")
		}
	})
}
