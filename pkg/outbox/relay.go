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
	// leaseName keys the single outbox_relay_lease row: one relay sends for
	// the whole table.
	leaseName = "relay"

	// Watchdog names for a turn and for a cleanup batch.
	watchdogIteration = "outbox-relay"
	watchdogCleanup   = "outbox-cleanup"

	// releaseTimeout bounds a stopping relay's attempt to give up its lease;
	// a lease not given up expires by itself.
	releaseTimeout = time.Second

	// markTimeout is the mark's own time on top of IterationTimeout. A send
	// may use up its turn, or be cut short by a stop, and still have events
	// Kafka confirmed: they are marked anyway, or every later turn would
	// send them again.
	markTimeout = 2 * time.Second
)

// Producer is what the relay needs from Kafka; *kafkax.Producer is one.
//
// Send writes the messages in order and returns how many leading messages
// the brokers confirmed; when fewer than all, err says what stopped the
// first unconfirmed one. Send returns by ctx's deadline: the lease and the
// watchdog are sized for a send within IterationTimeout and a mark within
// two seconds more.
type Producer interface {
	Send(ctx context.Context, messages []kafkax.Message) (int, error)
}

// RelayConfig configures a Relay.
type RelayConfig struct {
	// BatchSize is how many events a turn reads from the head of the queue.
	// After a failed turn the relay reads one event at a time until a turn
	// succeeds.
	BatchSize int
	// IdleDelay is the pause after a turn that found the queue empty, and
	// between a waiting relay's looks at the lease. A turn that sent
	// anything is followed at once.
	IdleDelay time.Duration
	// IterationTimeout bounds a turn: taking the lease, reading a batch and
	// sending it. Marking what was confirmed has two seconds more.
	IterationTimeout time.Duration
	// LeaseTTL is how long the lease lasts after its last extension. The
	// holder extends it only when less than IterationTimeout plus the mark's
	// two seconds is left: every three seconds with the defaults. A dead
	// relay is replaced LeaseTTL after its last extension. LeaseTTL must
	// exceed IterationTimeout plus two seconds.
	LeaseTTL time.Duration

	// RetryMinDelay and RetryMaxDelay bound the pause after a failed turn,
	// which doubles from one to the other. Attempts are unlimited.
	RetryMinDelay time.Duration
	RetryMaxDelay time.Duration
	// RetryJitter shifts each such pause by up to this share either way:
	// 0.2 is 20 %.
	RetryJitter float64

	// Retention is how long a sent event is kept.
	Retention time.Duration
	// CleanupInterval is the pause between passes that delete sent events
	// older than Retention.
	CleanupInterval time.Duration
	// CleanupBatchSize caps the rows one cleanup statement deletes.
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

// Validate checks the rules the field types cannot express.
func (c RelayConfig) Validate() error {
	switch {
	case c.BatchSize < 1:
		return errors.New("outbox batch size: must be at least 1")
	case c.IdleDelay <= 0:
		// Without a pause an idle relay would query the database nonstop.
		return errors.New("outbox idle delay: must be positive")
	case c.IterationTimeout <= 0:
		return errors.New("outbox iteration timeout: must be positive")
	// A working relay must never lose its lease mid-send or mid-mark, so
	// the lease outlasts a turn and its mark.
	case c.LeaseTTL <= c.IterationTimeout+markTimeout:
		return fmt.Errorf("outbox lease TTL: must be longer than the iteration timeout and the %s of the mark together", markTimeout)
	case c.RetryMinDelay <= 0:
		return errors.New("outbox retry min delay: must be positive")
	case c.RetryMaxDelay < c.RetryMinDelay:
		return errors.New("outbox retry max delay: must not be shorter than the min delay")
	case c.RetryJitter < 0 || c.RetryJitter >= 1:
		return errors.New("outbox retry jitter: must be at least 0 and below 1")
	case c.Retention <= 0:
		// Without retention an event would be deleted as soon as it is
		// sent, leaving nothing to look up.
		return errors.New("outbox retention: must be positive")
	case c.CleanupInterval <= 0:
		return errors.New("outbox cleanup interval: must be positive")
	case c.CleanupBatchSize < 1:
		return errors.New("outbox cleanup batch size: must be at least 1")
	}
	return nil
}

// Relay moves outbox events to Kafka.
//
// Any number of relays may run on one table, one per service instance: the
// lease holder sends, the others wait for the lease to expire. A turn makes
// sure of the lease, reads the head of the queue in seq order, sends it
// within IterationTimeout and marks only what Kafka confirmed; a waiting
// relay only reads the lease. An event is tried until it is sent.
//
// A failed turn is retried after a growing pause with the head alone. The
// events behind a failed head may lie in other partitions and be written
// already; resending the whole batch would write them again at every
// attempt.
//
// Between turns the holder deletes sent events older than Retention, one
// batch at a time.
type Relay struct {
	cfg      RelayConfig
	pool     *pgxpool.Pool
	producer Producer
	logger   *slog.Logger
	watchdog *obs.Watchdog

	queries *outboxdb.Queries
	// holder names this relay in the lease. A restarted relay is a new
	// holder and waits for the old lease to expire like any other.
	holder uuid.UUID
	// holding is whether this relay held the lease when it last asked, and
	// leaseUntil is when it stops counting on it. The database's clock
	// decides expiry; leaseUntil is counted from before the statement that
	// set it, so it is never later than the database's while both clocks
	// run at the same rate.
	//
	// A paused machine, such as a frozen VM or a sleeping laptop, breaks
	// that: the relay wakes and keeps starting turns beside the relay that
	// took over until it next asks the database, three seconds at most with
	// the defaults. That costs duplicates, which consumers drop, and loses
	// nothing.
	//
	// Only Run's goroutine touches the two.
	holding    bool
	leaseUntil time.Time

	queue *queueCollector
}

// NewRelay returns a relay that has not touched the database yet; Run
// starts it. The relay runs each statement outside any transaction, so it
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

// Collectors returns the queue metrics, for Telemetry.Register. They are
// read from the table at every scrape, so a hung relay, or one without the
// lease, still shows how many events wait and for how long.
func (r *Relay) Collectors() []prometheus.Collector {
	return []prometheus.Collector{r.queue}
}

// Run sends events until ctx is cancelled, then gives up the lease and
// returns. Nothing stops it earlier: an unreachable database or Kafka is
// asked again after a pause. Run is called once.
func (r *Relay) Run(ctx context.Context) {
	defer r.releaseLease()

	var (
		// retryDelay is the last failed turn's pause before jitter; zero
		// after a turn that succeeded.
		retryDelay time.Duration
		// nextCleanup is when the next cleanup pass starts; the zero time
		// starts one with the first turn that holds the lease.
		nextCleanup time.Time
	)
	for ctx.Err() == nil {
		// The head alone after a failed turn.
		batch := r.cfg.BatchSize
		if retryDelay > 0 {
			batch = 1
		}
		sent, err := r.iterate(ctx, batch)
		if err != nil {
			if ctx.Err() != nil {
				// Stopping: the turn failed because ctx ended.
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

		// A cleanup pass is spread over turns, one batch after each, so
		// waiting events never wait for a long delete. A full batch means
		// more is left, and the pass goes on after the next turn.
		passGoesOn := false
		if r.holding && !time.Now().Before(nextCleanup) {
			passGoesOn = r.cleanup(ctx) == r.cfg.CleanupBatchSize
			if !passGoesOn {
				nextCleanup = time.Now().Add(r.cfg.CleanupInterval)
			}
		}

		// Pause only on an empty queue or while waiting for the lease: events
		// written during a send, however short its batch, must not wait out
		// a pause.
		if sent == 0 && !passGoesOn {
			sleep(ctx, r.cfg.IdleDelay)
		}
	}
}

// iterate makes one turn: lease, batch, send, mark. It returns how many
// events it sent and marked; a relay without the lease sends none.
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
	// Only what Kafka confirmed is marked, after a failed send too: the
	// events behind the first failure stay pending and go again, in order,
	// next turn.
	if confirmed > 0 {
		// The mark has its own deadline, detached from the turn's: a send
		// that returned because the turn ran out of time, or because the
		// relay is stopping, left ctx done, and a mark under it would fail
		// before it reached the database.
		markCtx, cancelMark := context.WithTimeout(context.WithoutCancel(ctx), markTimeout)
		err := r.queries.MarkSent(markCtx, r.pool, ids[:confirmed])
		cancelMark()
		if err != nil {
			// The events are in Kafka and still pending here: they go once
			// more, and consumers drop the copies.
			return 0, errors.Join(sendErr, fmt.Errorf("mark %d events sent: %w", confirmed, err))
		}
	}
	if sendErr != nil {
		return confirmed, fmt.Errorf("send %d events, %d confirmed: %w", len(messages), confirmed, sendErr)
	}
	return confirmed, nil
}

// ensureLease makes sure the lease is this relay's for longer than a turn
// can take, IterationTimeout plus markTimeout, and leaves the answer in
// r.holding. It writes to the database only when it must: relays run in
// every instance and are idle most of the time, and would otherwise commit
// a transaction every turn.
func (r *Relay) ensureLease(ctx context.Context) error {
	// The holder asks nothing while enough of its lease is left.
	if r.holding && time.Until(r.leaseUntil) > r.cfg.IterationTimeout+markTimeout {
		return nil
	}

	// A waiting relay reads first and takes only a lease nobody holds or
	// whose holder let it expire.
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

	// Taken before the statement: the database counts the lease from a later
	// moment on its own clock, so the relay stops counting on the lease no
	// later than the database lets another relay have it.
	asked := time.Now()
	taken, err := r.queries.TakeLease(ctx, r.pool, outboxdb.TakeLeaseParams{
		Name:   leaseName,
		Holder: r.holder,
		Ttl:    r.cfg.LeaseTTL,
	})
	if err != nil {
		return fmt.Errorf("take the lease: %w", err)
	}
	// Noted before anything else can fail, so a relay stopped mid-turn
	// still knows it has a lease to give up.
	r.noteLease(taken == 1)
	if r.holding {
		r.leaseUntil = asked.Add(r.cfg.LeaseTTL)
	}
	return nil
}

// cleanup deletes one batch of sent events older than Retention and returns
// how many it deleted. A failed delete deleted nothing, and the events wait
// for the next pass.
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
		// Quiet when the relay is stopping: the stop cut the delete short.
		if ctx.Err() == nil {
			r.logger.Warn("outbox cleanup failed, the next pass tries again", "error", err.Error())
		}
		return 0
	}
	return int(deleted)
}

// noteLease logs when the relay gains or loses the lease, so the log shows
// which instance sends.
func (r *Relay) noteLease(held bool) {
	switch {
	case held && !r.holding:
		r.logger.Info("outbox relay took the lease: this instance sends", "holder", r.holder.String())
	case !held && r.holding:
		r.logger.Warn("outbox relay lost the lease: another instance sends", "holder", r.holder.String())
	}
	r.holding = held
}

// releaseLease gives the lease up, so another relay takes over at once
// rather than at expiry. Run's ctx is cancelled by now, so the statement
// gets a short deadline of its own.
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

// withJitter shifts d by a random share of up to jitter either way, so
// relays stopped by one outage do not all retry at the same instant.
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
