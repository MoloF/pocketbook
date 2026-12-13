// Package outboxtest is the contract of package outbox written as tests. A
// service that uses the outbox runs it against its own database: the one
// built by its whole history of migrations, under its own role. What passes
// here is then known to hold in the schema of that service and not only in
// the one the package was written against.
//
// The set needs PostgreSQL and no Kafka: a producer of its own stands in
// for the brokers. What takes a real Kafka is tested in package outbox.
//
// Only tests import it.
package outboxtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
)

const (
	// testTimeout is the deadline of the context every test of the set
	// works under.
	testTimeout = 2 * time.Minute
	// waitTimeout is how long a test waits for one thing to happen.
	waitTimeout = 30 * time.Second
	// pollInterval is how often a test looks at the database while it waits
	// for the relay to have changed it.
	pollInterval = 5 * time.Millisecond

	topic = "outboxtest.events"
)

// event is the smallest message Add takes: an envelope that is its own
// event. The tests then need the contract of no domain.
type event struct{ *commonv1.Envelope }

func (e event) GetEnvelope() *commonv1.Envelope { return e.Envelope }

// NewEvent returns an event for a test, with an event_id of its own.
// entityVersion is the one thing a test can tell its events apart by once
// they are in Kafka: the number of the event among the events of its key,
// as a rule.
//
// The id is a UUID v7, as the ids of real events are, and grows in the
// order the events are made. A test of the order the relay sends in makes
// its events in another order than it writes them: the relay can then have
// the order of the writes from one place only, the seq of the outbox.
func NewEvent(entityVersion int64) outbox.Message {
	return event{&commonv1.Envelope{
		EventId:       uuid.Must(uuid.NewV7()).String(),
		EntityVersion: entityVersion,
	}}
}

// Run runs the set. newDatabase returns a pool, under the role of the
// service, to a database that no other test uses: one built by the whole
// history of the service and closed when its test ends. Every test of the
// set asks for one.
func Run(t *testing.T, newDatabase func(t *testing.T) *pgxpool.Pool) {
	tests := []struct {
		name string
		run  func(t *testing.T, pool *pgxpool.Pool)
	}{
		{"the tables are in the schema of the role", tablesAreInPlace},
		{"an event is written with its transaction or not at all", eventFollowsItsTransaction},
		{"an event that could never be sent is refused", unsendableEventIsRefused},
		{"one relay holds the lease at a time", leaseHasOneHolder},
		{"the relay sends the head of the queue in order and marks what is confirmed", relaySendsInOrder},
		{"the sent events past the retention are deleted, a batch at a time", oldSentEventsAreDeleted},
		{"the metrics show the queue whatever the relay does", metricsShowTheQueue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t, newDatabase(t))
		})
	}
}

func tablesAreInPlace(t *testing.T, pool *pgxpool.Pool) {
	if err := outbox.Check(testContext(t), pool); err != nil {
		t.Errorf("Check = %v, want nil on the migrated schema of the service", err)
	}
}

func eventFollowsItsTransaction(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	ctx, traceParent := contextWithTrace(ctx, t)
	message := NewEvent(7)

	rolledBack, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Also when the test fails before its own rollback: a pool does not
	// close while a transaction holds one of its connections.
	defer func() { _ = rolledBack.Rollback(ctx) }()
	if err := outbox.Add(ctx, rolledBack, outbox.Event{Topic: topic, Key: "player-1", Message: message}); err != nil {
		t.Fatalf("Add = %v, want nil", err)
	}
	if err := rolledBack.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := count(ctx, t, pool, "true"); got != 0 {
		t.Fatalf("%d events in the outbox after the rollback of the caller, want 0", got)
	}

	add(ctx, t, pool, "player-1", message)
	if got := count(ctx, t, pool, "true"); got != 1 {
		t.Fatalf("%d events in the outbox after the commit of the caller, want 1", got)
	}

	var (
		id                    uuid.UUID
		eventType, key, where string
		status                string
		headers, payload      []byte
		published             bool
	)
	err = pool.QueryRow(ctx, `
		SELECT id, event_type, topic, partition_key, status, headers, payload, published_at IS NOT NULL
		FROM outbox_events`).Scan(&id, &eventType, &where, &key, &status, &headers, &payload, &published)
	if err != nil {
		t.Fatal(err)
	}
	if want := message.GetEnvelope().GetEventId(); id.String() != want {
		t.Errorf("id of the row = %s, want the event_id of the envelope %s", id, want)
	}
	if want := string(message.ProtoReflect().Descriptor().FullName()); eventType != want {
		t.Errorf("event_type = %q, want the full name of the message %q", eventType, want)
	}
	if where != topic || key != "player-1" {
		t.Errorf("topic and key = %q, %q; want %q, %q", where, key, topic, "player-1")
	}
	if status != "pending" || published {
		t.Errorf("status = %q, published: %v; want a pending event that is not published", status, published)
	}
	var stored map[string]string
	if err := json.Unmarshal(headers, &stored); err != nil {
		t.Fatalf("headers %s: %v", headers, err)
	}
	if got := stored[kafkax.HeaderTraceParent]; got != traceParent {
		t.Errorf("stored %s = %q, want the trace of the call of Add %q", kafkax.HeaderTraceParent, got, traceParent)
	}
	var decoded commonv1.Envelope
	if err := proto.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if !proto.Equal(&decoded, message.GetEnvelope()) {
		t.Errorf("payload decodes to %v, want %v", &decoded, message.GetEnvelope())
	}
}

func unsendableEventIsRefused(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	valid := NewEvent(1)

	tests := []struct {
		name  string
		event outbox.Event
	}{
		{"no topic", outbox.Event{Key: "player-1", Message: valid}},
		{"no key", outbox.Event{Topic: topic, Message: valid}},
		{"no message", outbox.Event{Topic: topic, Key: "player-1"}},
		{"a message that is a nil pointer", outbox.Event{Topic: topic, Key: "player-1", Message: event{}}},
		{"a message without an envelope", outbox.Event{Topic: topic, Key: "player-1", Message: withoutEnvelope{&commonv1.Envelope{}}}},
		{"no event_id", outbox.Event{Topic: topic, Key: "player-1", Message: event{&commonv1.Envelope{}}}},
		{"an event_id that is not a UUID", outbox.Event{Topic: topic, Key: "player-1", Message: event{&commonv1.Envelope{EventId: "bet-42"}}}},
		{"the zero UUID as the event_id", outbox.Event{Topic: topic, Key: "player-1", Message: event{&commonv1.Envelope{EventId: uuid.Nil.String()}}}},
		// The producer sends no message over its limit, so the relay could
		// never send this one.
		{"a message larger than Kafka takes", outbox.Event{Topic: topic, Key: "player-1", Message: event{&commonv1.Envelope{
			EventId: uuid.Must(uuid.NewV7()).String(),
			BrandId: strings.Repeat("x", kafkax.MaxMessageBytes),
		}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Does nothing after a commit.
			defer func() { _ = tx.Rollback(ctx) }()
			if err := outbox.Add(ctx, tx, tt.event); err == nil {
				t.Error("Add = nil, want an error")
			}
			// The refusal came before the first statement: the transaction
			// of the caller is as it was and commits.
			if err := tx.Commit(ctx); err != nil {
				t.Errorf("commit after the refusal = %v, want nil", err)
			}
		})
	}
	if got := count(ctx, t, pool, "true"); got != 0 {
		t.Errorf("%d events in the outbox, want 0: every one of them was refused", got)
	}
}

// withoutEnvelope is a message whose envelope is not set.
type withoutEnvelope struct{ *commonv1.Envelope }

func (withoutEnvelope) GetEnvelope() *commonv1.Envelope { return nil }

// The statement of the lease, step by step, each step on what the one
// before it left.
func leaseHasOneHolder(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	queries := outboxdb.New()
	first, second := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	const name = "relay"

	runOut := func(t *testing.T) {
		if _, err := pool.Exec(ctx, `UPDATE outbox_relay_lease SET expires_at = now() - interval '1 second'`); err != nil {
			t.Fatal(err)
		}
	}
	releasedBy := func(holder uuid.UUID) func(t *testing.T) {
		return func(t *testing.T) {
			if err := queries.ReleaseLease(ctx, pool, outboxdb.ReleaseLeaseParams{Name: name, Holder: holder}); err != nil {
				t.Fatal(err)
			}
		}
	}

	steps := []struct {
		name string
		// prepare changes the lease before the relay of the step asks for
		// it; nil: nothing changes.
		prepare func(t *testing.T)
		// holder is the relay that asks for the lease, want whether it gets
		// it.
		holder uuid.UUID
		want   bool
	}{
		{name: "nobody holds the lease: the first relay takes it", holder: first, want: true},
		{name: "the lease is held and has not run out: the second relay does not get it", holder: second, want: false},
		{name: "the holder extends its own lease", holder: first, want: true},
		{name: "the lease has run out: the second relay takes it", prepare: runOut, holder: second, want: true},
		{name: "the first relay comes back and finds the lease taken", holder: first, want: false},
		{name: "a relay cannot give up a lease it does not hold", prepare: releasedBy(first), holder: first, want: false},
		{name: "the holder gives the lease up: the first relay takes it at once", prepare: releasedBy(second), holder: first, want: true},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			if step.prepare != nil {
				step.prepare(t)
			}
			taken, err := queries.TakeLease(ctx, pool, outboxdb.TakeLeaseParams{Name: name, Holder: step.holder, Ttl: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			if got := taken == 1; got != step.want {
				t.Errorf("lease taken: %v, want %v", got, step.want)
			}
		})
	}

	// However many relays asked, the lease is one row.
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_relay_lease`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("the lease table holds %d rows, want one", rows)
	}
}

func relaySendsInOrder(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	const (
		events = 25
		batch  = 10
		// The first send confirms this many messages of its batch and fails
		// on the next one.
		confirmedOfFirst = 4
	)

	// The events are made from the last to the first, so that their ids
	// fall as they are written: a relay that sent by id would send them
	// backwards.
	made := make([]outbox.Message, events+1)
	for n := events; n >= 1; n-- {
		made[n] = NewEvent(int64(n))
	}
	var written []string
	for n := 1; n <= events; n++ {
		message := made[n]
		written = append(written, message.GetEnvelope().GetEventId())
		add(ctx, t, pool, fmt.Sprintf("player-%d", n%3), message)
	}

	kafka := &producer{confirmOf: map[int]int{0: confirmedOfFirst}}
	cfg := relayConfig()
	cfg.BatchSize = batch
	startRelay(t, cfg, pool, kafka)

	eventually(t, "every event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'pending'") == 0
	})

	if got := kafka.confirmedIDs(t); !slices.Equal(got, written) {
		t.Errorf("Kafka confirmed the events\n%v\nwant them once each, in the order they were written:\n%v", got, written)
	}
	// What the next sends were given tells what the first one left behind:
	// the events it had confirmed were marked, and the ones behind the
	// failure were not, the unconfirmed ones of its own batch included. The
	// send after a failure is given the head of the queue alone, and the
	// one after that a whole batch again.
	calls := kafka.callIDs(t)
	if len(calls) < 3 {
		t.Fatalf("the producer was called %d times, want the failed send to be followed by two more at the least", len(calls))
	}
	if want := written[:batch]; !slices.Equal(calls[0], want) {
		t.Errorf("the first send was given\n%v\nwant the head of the queue:\n%v", calls[0], want)
	}
	if want := written[confirmedOfFirst : confirmedOfFirst+1]; !slices.Equal(calls[1], want) {
		t.Errorf("the send after the failure was given\n%v\nwant the first unconfirmed event alone:\n%v", calls[1], want)
	}
	if want := written[confirmedOfFirst+1 : confirmedOfFirst+1+batch]; !slices.Equal(calls[2], want) {
		t.Errorf("the send after the head had gone was given\n%v\nwant a whole batch from the next event on:\n%v", calls[2], want)
	}
	if got := count(ctx, t, pool, "status = 'sent' AND published_at IS NOT NULL"); got != events {
		t.Errorf("%d events are sent and have the time of it, want all %d", got, events)
	}
}

func oldSentEventsAreDeleted(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	const (
		oldSent   = 25
		freshSent = 3
		pending   = 2
		batch     = 10
		retention = 24 * time.Hour
	)

	// The key says what becomes of the event below.
	for n := range oldSent {
		add(ctx, t, pool, "old-sent", NewEvent(int64(n)))
	}
	for n := range freshSent {
		add(ctx, t, pool, "fresh-sent", NewEvent(int64(n)))
	}
	for n := range pending {
		add(ctx, t, pool, "old-pending", NewEvent(int64(n)))
	}
	add(ctx, t, pool, "old-failed", NewEvent(0))
	for _, statement := range []string{
		`UPDATE outbox_events SET status = 'sent', published_at = now() - interval '25 hours' WHERE partition_key = 'old-sent'`,
		`UPDATE outbox_events SET status = 'sent', published_at = now() - interval '23 hours' WHERE partition_key = 'fresh-sent'`,
		`UPDATE outbox_events SET created_at = now() - interval '3 days' WHERE partition_key IN ('old-pending', 'old-failed')`,
		`UPDATE outbox_events SET status = 'failed' WHERE partition_key = 'old-failed'`,
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	left := func(key string) int { return count(ctx, t, pool, "partition_key = '"+key+"'") }

	// One statement deletes one batch.
	deleted, err := outboxdb.New().DeleteSent(ctx, pool, outboxdb.DeleteSentParams{Retention: retention, Batch: batch})
	if err != nil {
		t.Fatal(err)
	}
	if deleted != batch || left("old-sent") != oldSent-batch {
		t.Errorf("one statement deleted %d events and left %d old sent ones, want a batch of %d deleted and %d left",
			deleted, left("old-sent"), batch, oldSent-batch)
	}
	if left("fresh-sent") != freshSent || left("old-pending") != pending || left("old-failed") != 1 {
		t.Errorf("after one statement: %d fresh sent, %d pending, %d failed events; want %d, %d and 1: none of them is to be deleted",
			left("fresh-sent"), left("old-pending"), left("old-failed"), freshSent, pending)
	}

	// The relay deletes the rest in one pass: the next pass is an hour
	// away, and the rest is more than one batch.
	cfg := relayConfig()
	cfg.Retention = retention
	cfg.CleanupBatchSize = batch
	cfg.CleanupInterval = time.Hour
	startRelay(t, cfg, pool, &producer{})

	eventually(t, "the old sent events to be deleted", func() bool { return left("old-sent") == 0 })
	eventually(t, "the pending events to be sent", func() bool { return count(ctx, t, pool, "status = 'pending'") == 0 })

	if left("fresh-sent") != freshSent {
		t.Errorf("%d of the %d events sent within the retention are left, want all", left("fresh-sent"), freshSent)
	}
	// Sent by the relay just now: old events, but fresh as sent ones.
	if left("old-pending") != pending {
		t.Errorf("%d of the %d events that were not sent yet are left, want all", left("old-pending"), pending)
	}
	if left("old-failed") != 1 || count(ctx, t, pool, "status = 'failed'") != 1 {
		t.Error("the failed event is gone or changed, want it left as the operator set it")
	}
}

func metricsShowTheQueue(t *testing.T, pool *pgxpool.Pool) {
	ctx := testContext(t)
	const events = 7

	relay := newRelay(t, relayConfig(), pool, &producer{})
	registry := prometheus.NewRegistry()
	registry.MustRegister(relay.Collectors()...)

	if pending, age := queueMetrics(t, registry); pending != 0 || age != 0 {
		t.Errorf("empty queue: outbox_pending_rows = %v, outbox_oldest_age_seconds = %v; want 0 and 0", pending, age)
	}

	for n := 1; n <= events; n++ {
		add(ctx, t, pool, "player-1", NewEvent(int64(n)))
	}
	// The relay stands: nothing is sent, and the metrics say so.
	pending, age := queueMetrics(t, registry)
	if pending != events {
		t.Errorf("outbox_pending_rows = %v with the relay standing, want the %d events written", pending, events)
	}
	if age <= 0 {
		t.Errorf("outbox_oldest_age_seconds = %v with the relay standing, want the age of the oldest event", age)
	}
	if _, later := queueMetrics(t, registry); later <= age {
		t.Errorf("outbox_oldest_age_seconds went from %v to %v with the relay standing, want it to grow", age, later)
	}

	run(t, relay)
	eventually(t, "every event to be marked sent", func() bool {
		return count(ctx, t, pool, "status = 'pending'") == 0
	})
	if pending, age := queueMetrics(t, registry); pending != 0 || age != 0 {
		t.Errorf("after the send: outbox_pending_rows = %v, outbox_oldest_age_seconds = %v; want 0 and 0", pending, age)
	}
}

// queueMetrics reads the two metrics of the queue as a scrape would. They
// must have no labels: an event has a key and an id, and neither may become
// one.
func queueMetrics(t *testing.T, registry *prometheus.Registry) (pending, oldestAge float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]float64{}
	for _, family := range families {
		if len(family.GetMetric()) != 1 {
			t.Fatalf("%s has %d series, want one", family.GetName(), len(family.GetMetric()))
		}
		metric := family.GetMetric()[0]
		if len(metric.GetLabel()) != 0 {
			t.Errorf("%s has the labels %v, want none", family.GetName(), metric.GetLabel())
		}
		values[family.GetName()] = metric.GetGauge().GetValue()
	}
	for _, name := range []string{"outbox_pending_rows", "outbox_oldest_age_seconds"} {
		if _, found := values[name]; !found {
			t.Fatalf("%s is not among the metrics %v", name, values)
		}
	}
	return values["outbox_pending_rows"], values["outbox_oldest_age_seconds"]
}

// producer stands in for Kafka. It keeps what it confirmed, in the order it
// was given it, and every batch it was called with.
type producer struct {
	// confirmOf says, by the number of a call from zero, how many messages
	// of its batch the call confirms before it fails on the next one. A
	// call that is not named confirms its whole batch.
	confirmOf map[int]int

	mu        sync.Mutex
	calls     [][]kafkax.Message
	confirmed []kafkax.Message
}

func (p *producer) Send(_ context.Context, messages []kafkax.Message) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	call := len(p.calls)
	p.calls = append(p.calls, slices.Clone(messages))

	confirm, fails := p.confirmOf[call]
	if !fails || confirm >= len(messages) {
		p.confirmed = append(p.confirmed, messages...)
		return len(messages), nil
	}
	p.confirmed = append(p.confirmed, messages[:confirm]...)
	return confirm, errors.New("the broker of the test did not confirm the message")
}

// confirmedIDs returns the event_id of every message the producer
// confirmed, in the order it confirmed them.
func (p *producer) confirmedIDs(t *testing.T) []string {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	return idsOf(t, p.confirmed)
}

// callIDs returns, call by call, the event_id of every message the producer
// was given.
func (p *producer) callIDs(t *testing.T) [][]string {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	calls := make([][]string, len(p.calls))
	for i, messages := range p.calls {
		calls[i] = idsOf(t, messages)
	}
	return calls
}

func idsOf(t *testing.T, messages []kafkax.Message) []string {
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

// relayConfig returns the configuration the relays of the set start from:
// the defaults, with the pauses cut down to what a test can wait for.
func relayConfig() outbox.RelayConfig {
	cfg := outbox.DefaultRelayConfig()
	cfg.IdleDelay = 5 * time.Millisecond
	cfg.RetryMinDelay = time.Millisecond
	cfg.RetryMaxDelay = 10 * time.Millisecond
	return cfg
}

func newRelay(t *testing.T, cfg outbox.RelayConfig, pool *pgxpool.Pool, kafka outbox.Producer) *outbox.Relay {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	watchdogConfig := obs.DefaultWatchdogConfig()
	watchdogConfig.DumpDir = t.TempDir()
	watchdog, err := obs.NewWatchdog(logger, watchdogConfig)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(cfg, pool, kafka, logger, watchdog)
	if err != nil {
		t.Fatal(err)
	}
	return relay
}

// run starts the relay and stops it when the test ends, before the pool of
// the test is closed.
func run(t *testing.T, relay *outbox.Relay) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func startRelay(t *testing.T, cfg outbox.RelayConfig, pool *pgxpool.Pool, kafka outbox.Producer) {
	t.Helper()
	run(t, newRelay(t, cfg, pool, kafka))
}

// add writes one event in a transaction of its own.
func add(ctx context.Context, t *testing.T, pool *pgxpool.Pool, key string, message outbox.Message) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Does nothing after a commit. After a failed Add it gives the
	// connection back: a pool does not close while a transaction holds one.
	defer func() { _ = tx.Rollback(ctx) }()
	if err := outbox.Add(ctx, tx, outbox.Event{Topic: topic, Key: key, Message: message}); err != nil {
		t.Fatalf("Add = %v, want nil", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// count returns how many events of the outbox match the condition.
func count(ctx context.Context, t *testing.T, pool *pgxpool.Pool, condition string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE "+condition).Scan(&n); err != nil {
		t.Fatalf("count the events where %s: %v", condition, err)
	}
	return n
}

// eventually waits until the relay has brought the database to the state
// reached reports. A test cannot be told by the relay that it has marked a
// row, so it looks, often, until waitTimeout.
func eventually(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !reached() {
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s", waitTimeout, what)
		}
		time.Sleep(pollInterval)
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// contextWithTrace returns a context that carries a span of a trace made up
// for the test, and the traceparent of that span.
func contextWithTrace(ctx context.Context, t *testing.T) (context.Context, string) {
	t.Helper()
	traceID, err := trace.TraceIDFromHex("0af7651916cd43dd8448eb211c80319c")
	if err != nil {
		t.Fatal(err)
	}
	spanID, err := trace.SpanIDFromHex("b7ad6b7169203331")
	if err != nil {
		t.Fatal(err)
	}
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	return ctx, obs.TraceParent(ctx)
}
