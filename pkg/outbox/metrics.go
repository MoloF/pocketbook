package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/outbox/outboxdb"
)

// queueTimeout is the time the query behind the two metrics has. A scrape
// that waits longer for its answer than Prometheus waits for the scrape is
// of no use.
const queueTimeout = 5 * time.Second

// queueCollector serves outbox_pending_rows and outbox_oldest_age_seconds.
//
// It asks the table at every scrape instead of being told by the relay. The
// two metrics are there to show a relay that does not send: one that hangs
// in a send, lost its Kafka or is not running at all. A number such a relay
// had to update would stand still exactly then.
//
// The metrics have no labels: an event has a key and an id, and neither may
// become a label.
type queueCollector struct {
	pool   *pgxpool.Pool
	logger *slog.Logger

	pending   *prometheus.Desc
	oldestAge *prometheus.Desc
}

func newQueueCollector(pool *pgxpool.Pool, logger *slog.Logger) *queueCollector {
	return &queueCollector{
		pool:   pool,
		logger: logger,
		pending: prometheus.NewDesc("outbox_pending_rows",
			"Events of the outbox that are not sent to Kafka yet.", nil, nil),
		oldestAge: prometheus.NewDesc("outbox_oldest_age_seconds",
			"How long the oldest event of the outbox that is not sent yet has waited; zero when none waits.", nil, nil),
	}
}

func (c *queueCollector) Describe(descs chan<- *prometheus.Desc) {
	descs <- c.pending
	descs <- c.oldestAge
}

// Collect reads the queue. When the database does not answer, the scrape
// gets neither metric: a value from before would read as a queue that is
// fine.
func (c *queueCollector) Collect(metrics chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), queueTimeout)
	defer cancel()

	state, err := outboxdb.New().QueueState(ctx, c.pool)
	if err != nil {
		c.logger.Error("outbox queue not read, its metrics are missing from this scrape", "error", err.Error())
		return
	}
	metrics <- prometheus.MustNewConstMetric(c.pending, prometheus.GaugeValue, float64(state.Pending))
	metrics <- prometheus.MustNewConstMetric(c.oldestAge, prometheus.GaugeValue, state.OldestAgeSeconds)
}
