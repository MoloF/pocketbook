package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
)

const (
	// leaseName is the name of the one row of outbox_relay_lease: one relay
	// sends for the whole table.
	leaseName = "relay"

	// The names the two pieces of work of the relay are watched under.
	watchdogIteration = "outbox-relay"
	watchdogCleanup   = "outbox-cleanup"

	// releaseTimeout is how long a stopping relay tries to give up its
	// lease. A lease that was not given up runs out by itself.
	releaseTimeout = time.Second

	// markTimeout is the time the mark of the confirmed events has, on top
	// of IterationTimeout. A send can use up the whole iteration, or be cut
	// off by a stop, and still have events that Kafka confirmed: they are
	// marked all the same, or every later iteration would send them again.
	markTimeout = 2 * time.Second
)

// Producer is all the relay needs of Kafka. *kafkax.Producer is one.
//
// Send writes the messages in the order given and returns how many of the
// first ones the brokers have confirmed; when that is fewer than all, err
// says what stopped the first one that is not.
//
// Send is back by the deadline of ctx. The relay counts on it: a turn is a
// send within IterationTimeout and a mark within markTimeout, and the lease
// and the watchdog are set by the two together.
type Producer interface {
	Send(ctx context.Context, messages []kafkax.Message) (int, error)
}

// RelayConfig is the configuration of a Relay.
type RelayConfig struct {
	// BatchSize is how many events are read from the head of the queue and
	// sent at once. After an iteration that failed the relay reads one
	// event at a time until an iteration succeeds: see Relay.
	BatchSize int
	// IdleDelay is the pause after a turn that found the queue empty. After
	// a turn that sent something, a full batch or one event, the next turn
	// follows at once. It is also the pause of a relay that does not hold
	// the lease before it looks at the lease again.
	IdleDelay time.Duration
	// IterationTimeout is the time one iteration has to take the lease,
	// read a batch and send it. The mark of what was confirmed has two
	// seconds of its own after that.
	IterationTimeout time.Duration
	// LeaseTTL is how long the lease lasts after the relay last extended it.
	// The holder extends it when less is left of it than an iteration and
	// its mark may take, IterationTimeout and two seconds, and not before:
	// with the defaults, every three seconds. A relay that died is replaced
	// LeaseTTL after it last extended the lease. LeaseTTL has to be longer
	// than IterationTimeout and the two seconds of the mark together.
	LeaseTTL time.Duration

	// RetryMinDelay and RetryMaxDelay are the pause after the first failed
	// iteration and the longest one; the pause doubles from one to the
	// other. There is no limit on the number of attempts.
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
	// RetryJitter moves every such pause by up to this share of itself,
	// either way: 0.2 is 20 %.
	RetryJitter float64

	// Retention is how long a sent event is kept.
	Retention time.Duration
	// CleanupInterval is the pause between two passes that delete the sent
	// events older than Retention.
	CleanupInterval time.Duration
	// CleanupBatchSize is how many events one statement of such a pass
	// deletes at most.
	CleanupBatchSize int
}

// DefaultRelayConfig returns the values a service starts with.
func DefaultRelayConfig() RelayConfig {
	return RelayConfig{
		BatchSize:        100,
		IdleDelay:        100 * time.Millisecond,
		IterationTimeout: 10 * time.Second,
		LeaseTTL:         15 * time.Second,
		RetryMinDelay:    200 * time.Millisecond,
		RetryMaxDelay:    10 * time.Second,
		RetryJitter:      0.2,
		Retention:        24 * time.Hour,
		CleanupInterval:  time.Minute,
		CleanupBatchSize: 1000,
	}
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c RelayConfig) Validate() error {
	switch {
	case c.BatchSize < 1:
		return errors.New("outbox batch size: must be at least 1")
	case c.IdleDelay <= 0:
		// With no pause a relay with nothing to send would ask the database
		// without a break.
		return errors.New("outbox idle delay: must be positive")
	case c.IterationTimeout <= 0:
		return errors.New("outbox iteration timeout: must be positive")
	// A send is cut off at the iteration timeout, and the mark that follows
	// it at markTimeout. A lease that lasts longer than both is still held
	// when that happens: a relay that works never loses it in the middle of
	// a send or of a mark.
	case c.LeaseTTL <= c.IterationTimeout+markTimeout:
		return fmt.Errorf("outbox lease TTL: must be longer than the iteration timeout and the %s of the mark together", markTimeout)
	case c.RetryMinDelay <= 0:
		return errors.New("outbox retry min delay: must be positive")
	case c.RetryMaxDelay < c.RetryMinDelay:
		return errors.New("outbox retry max delay: must not be shorter than the min delay")
	case c.RetryJitter < 0 || c.RetryJitter >= 1:
		return errors.New("outbox retry jitter: must be at least 0 and below 1")
	case c.Retention <= 0:
		// With no retention an event would be deleted the moment it is
		// sent, and nobody could look up what was sent.
		return errors.New("outbox retention: must be positive")
	case c.CleanupInterval <= 0:
		return errors.New("outbox cleanup interval: must be positive")
	case c.CleanupBatchSize < 1:
		return errors.New("outbox cleanup batch size: must be at least 1")
	}
	return nil
}

// Relay moves the events of the outbox to Kafka.
//
// Any number of relays may run on one table, one in every instance of a
// service: the one that holds the lease sends, the others wait for the
// lease to run out. How one turn of the holder goes:
//
//  1. It makes sure the lease is its own for longer than the turn can take.
//     Most turns that costs nothing: the relay remembers until when it has
//     the lease, and writes to the database only to take the lease or to
//     extend one that is about to get too short. A relay that waits for the
//     lease only reads, until the lease is there to take.
//  2. It reads the head of the queue: the first BatchSize pending events in
//     the order of seq.
//  3. It sends them in that order, within what is left of
//     IterationTimeout.
//  4. It marks sent the events Kafka has confirmed, and no other. After a
//     failed send it pauses, longer every time, and starts again from the
//     head: an event is tried until it is sent.
//
// After a turn that failed, the next turns read one event, the head, until
// a turn succeeds. A send can fail on the head and still have written the
// events behind it, which lie in other partitions: with nothing confirmed
// before them they stay unmarked, and a relay that sent the whole batch
// again at every attempt would write them to Kafka again every time, for as
// long as the head cannot be sent.
//
// Between two turns the holder deletes, one batch at a time, the sent
// events that are older than Retention.
type Relay struct {
	cfg      RelayConfig
	pool     *pgxpool.Pool
	producer Producer
	logger   *slog.Logger
	watchdog *obs.Watchdog

	queries *outboxdb.Queries
	// holder names this relay in the lease. It is made up at the start: a
	// relay that restarts is a new one and waits like any other for the
	// lease of the old one to run out.
	holder uuid.UUID
	// holding tells whether this relay held the lease when it last asked
	// for it, and leaseUntil is the moment the relay counts on the lease
	// until. The clock of the database decides when a lease runs out; this
	// moment is counted from before the statement that set it, so it is no
	// later than the one the database keeps for as long as the clock of
	// this process runs as fast as the clock of the database.
	//
	// It does not when the machine of the relay is paused, a virtual
	// machine that is frozen or a laptop that sleeps: the clock the relay
	// counts by stands still, the lease runs out in the database, and the
	// relay that wakes up goes on starting turns until it next asks the
	// database, for three seconds at the most with the defaults, beside the
	// relay that took the lease. The price is events sent twice, which a
	// consumer drops; none is lost.
	//
	// Only the goroutine of Run reads and writes the two.
	holding    bool
	leaseUntil time.Time

	queue *queueCollector
}

// NewRelay returns a relay that has not touched the database yet. Run
// starts it.
//
// The relay runs every statement on its own, outside any transaction, so it
// takes a pool.
func NewRelay(cfg RelayConfig, pool *pgxpool.Pool, producer Producer, logger *slog.Logger, watchdog *obs.Watchdog) (*Relay, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Relay{
		cfg:      cfg,
		pool:     pool,
		producer: producer,
		logger:   logger,
		watchdog: watchdog,
		queries:  outboxdb.New(),
		holder:   uuid.Must(uuid.NewV7()),
		queue:    newQueueCollector(pool, logger),
	}, nil
}

// Collectors returns the metrics of the queue, for Telemetry.Register.
//
// They are read from the table at every scrape, whatever the relay does: a
// relay that hangs, or one that does not hold the lease, still shows how
// many events wait and for how long.
func (r *Relay) Collectors() []prometheus.Collector {
	return []prometheus.Collector{r.queue}
}

// Run sends events until ctx is cancelled, then gives up the lease and
// returns. Nothing it runs into stops it: a database or a Kafka that is
// away is asked again after a pause.
//
// Run is called once.
func (r *Relay) Run(ctx context.Context) {
	defer r.releaseLease()

	var (
		// retryDelay is the pause after the last failed iteration, before
		// the random share; zero after one that succeeded.
		retryDelay time.Duration
		// nextCleanup is when the next pass of the cleanup starts. The zero
		// time: with the first turn that holds the lease.
		nextCleanup time.Time
	)
	for ctx.Err() == nil {
		// One event after a turn that failed, the whole batch otherwise.
		batch := r.cfg.BatchSize
		if retryDelay > 0 {
			batch = 1
		}
		sent, err := r.iterate(ctx, batch)
		if err != nil {
			if ctx.Err() != nil {
				// The relay is stopping and took the iteration with it.
				return
			}
			retryDelay = min(max(2*retryDelay, r.cfg.RetryMinDelay), r.cfg.RetryMaxDelay)
			pause := withJitter(retryDelay, r.cfg.RetryJitter)
			r.logger.Warn("outbox relay iteration failed, it is tried again",
				"error", err.Error(), "retry_in", pause.String())
			sleep(ctx, pause)
			continue
		}
		retryDelay = 0

		// A pass of the cleanup is spread over the turns, one batch after
		// each: the events that wait to be sent never wait for a long
		// delete. A batch that came back full means there is more, and the
		// pass goes on with the next turn.
		passGoesOn := false
		if r.holding && !time.Now().Before(nextCleanup) {
			passGoesOn = r.cleanup(ctx) == r.cfg.CleanupBatchSize
			if !passGoesOn {
				nextCleanup = time.Now().Add(r.cfg.CleanupInterval)
			}
		}

		// The pause is for an empty queue, and for a relay that waits for
		// the lease. After a turn that sent something the next one follows
		// at once, however short the batch was: events that came in during
		// the send do not wait out a pause.
		if sent == 0 && !passGoesOn {
			sleep(ctx, r.cfg.IdleDelay)
		}
	}
}

// iterate makes one turn: the lease, the first batch events of the queue,
// the send, the mark. It returns how many events it sent and marked; a relay
// that does not hold the lease sends none.
func (r *Relay) iterate(ctx context.Context, batch int) (sent int, err error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.IterationTimeout)
	defer cancel()
	end := r.watchdog.Begin(watchdogIteration, r.cfg.IterationTimeout+markTimeout)
	defer end()

	if err := r.ensureLease(ctx); err != nil {
		return 0, err
	}
	if !r.holding {
		return 0, nil
	}

	rows, err := r.queries.ListPending(ctx, r.pool, int32(batch))
	if err != nil {
		return 0, fmt.Errorf("read the queue: %w", err)
	}
	if len(rows) == 0 {
		return 0, nil
	}

	ids := make([]uuid.UUID, len(rows))
	messages := make([]kafkax.Message, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
		messages[i] = kafkax.Message{
			Topic:     row.Topic,
			Key:       row.PartitionKey,
			EventType: row.EventType,
			Payload:   row.Payload,
		}
		if err := json.Unmarshal(row.Headers, &messages[i].Headers); err != nil {
			return 0, fmt.Errorf("read the headers of the event %s: %w", row.ID, err)
		}
	}

	confirmed, sendErr := r.producer.Send(ctx, messages)
	if confirmed < 0 || confirmed > len(messages) {
		return 0, fmt.Errorf("the producer confirmed %d of %d messages", confirmed, len(messages))
	}
	// Only what Kafka has confirmed is marked, also after a failed send: the
	// events behind the first one that failed stay pending and are sent
	// again, in their order, with the next turn.
	if confirmed > 0 {
		// The mark does not share the deadline of the turn, nor its
		// cancellation. A send that returned because the turn ran out of
		// time, or because the relay is stopping, has left a context that is
		// done, and a mark under it would fail before it reached the
		// database.
		markCtx, cancelMark := context.WithTimeout(context.WithoutCancel(ctx), markTimeout)
		err := r.queries.MarkSent(markCtx, r.pool, ids[:confirmed])
		cancelMark()
		if err != nil {
			// The events are in Kafka and still pending here: they are sent
			// once more, and a consumer drops the copies.
			return 0, errors.Join(sendErr, fmt.Errorf("mark %d events sent: %w", confirmed, err))
		}
	}
	if sendErr != nil {
		return confirmed, fmt.Errorf("send %d events, %d confirmed: %w", len(messages), confirmed, sendErr)
	}
	return confirmed, nil
}

// ensureLease makes sure, before a turn sends anything, that the lease is
// this relay's for longer than the turn can take: IterationTimeout for the
// send and markTimeout for the mark. It leaves the answer in r.holding.
//
// It writes to the database only when it has to. A relay that runs in every
// instance of a service, most of the time with nothing to send, would
// otherwise commit a transaction at every turn.
func (r *Relay) ensureLease(ctx context.Context) error {
	// The holder: nothing to ask while enough of its lease is left.
	if r.holding && time.Until(r.leaseUntil) > r.cfg.IterationTimeout+markTimeout {
		return nil
	}

	// A relay that waits looks first, and takes only a lease that is there
	// to take: nobody holds it, or the holder let it run out.
	if !r.holding {
		held, err := r.queries.LeaseHeldByAnother(ctx, r.pool, outboxdb.LeaseHeldByAnotherParams{
			Name:   leaseName,
			Holder: r.holder,
		})
		if err != nil {
			return fmt.Errorf("look at the lease: %w", err)
		}
		if held {
			return nil
		}
	}

	// Taken before the statement: the database counts the lease from its
	// own clock at a moment after this one, so the relay stops counting on
	// the lease no later than the database lets another relay have it.
	asked := time.Now()
	taken, err := r.queries.TakeLease(ctx, r.pool, outboxdb.TakeLeaseParams{
		Name:   leaseName,
		Holder: r.holder,
		Ttl:    r.cfg.LeaseTTL,
	})
	if err != nil {
		return fmt.Errorf("take the lease: %w", err)
	}
	// Noted before anything else can fail: a relay that is stopped in the
	// middle of this turn still knows it has a lease to give up.
	r.noteLease(taken == 1)
	if r.holding {
		r.leaseUntil = asked.Add(r.cfg.LeaseTTL)
	}
	return nil
}

// cleanup deletes one batch of the sent events older than Retention and
// returns how many it deleted. A delete that failed has deleted nothing:
// the events stay for the next pass.
func (r *Relay) cleanup(ctx context.Context) int {
	batchCtx, cancel := context.WithTimeout(ctx, r.cfg.IterationTimeout)
	defer cancel()
	end := r.watchdog.Begin(watchdogCleanup, r.cfg.IterationTimeout)
	defer end()

	deleted, err := r.queries.DeleteSent(batchCtx, r.pool, outboxdb.DeleteSentParams{
		Retention: r.cfg.Retention,
		Batch:     int32(r.cfg.CleanupBatchSize),
	})
	if err != nil {
		// Not when the relay is stopping and took the delete with it.
		if ctx.Err() == nil {
			r.logger.Warn("outbox cleanup failed, the next pass tries again", "error", err.Error())
		}
		return 0
	}
	return int(deleted)
}

// noteLease writes a line when the relay gets the lease and when it loses
// it: which instance of a service sends is then in the log.
func (r *Relay) noteLease(held bool) {
	switch {
	case held && !r.holding:
		r.logger.Info("outbox relay took the lease: this instance sends", "holder", r.holder.String())
	case !held && r.holding:
		r.logger.Warn("outbox relay lost the lease: another instance sends", "holder", r.holder.String())
	}
	r.holding = held
}

// releaseLease gives the lease up, so that another relay takes over at once
// and not when the lease runs out. The context of Run is cancelled by now,
// so the statement gets a short time of its own.
func (r *Relay) releaseLease() {
	if !r.holding {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	err := r.queries.ReleaseLease(ctx, r.pool, outboxdb.ReleaseLeaseParams{Name: leaseName, Holder: r.holder})
	if err != nil {
		r.logger.Warn("outbox relay did not give up the lease, it runs out by itself",
			"holder", r.holder.String(), "error", err.Error())
	}
}

// withJitter moves d by a random share of itself, up to jitter either way,
// so that the relays stopped by one outage do not all try again at the same
// instant.
func withJitter(d time.Duration, jitter float64) time.Duration {
	// A number in [-jitter, +jitter).
	share := (rand.Float64()*2 - 1) * jitter
	return d + time.Duration(float64(d)*share)
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
