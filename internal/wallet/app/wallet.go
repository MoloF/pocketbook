package app

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/idem"
)

// Wallet runs the operations of the gRPC API: the bets, the deposits, the
// balances, the ledger's entries and the brands' settings.
type Wallet struct {
	cfg Config
	// pool is the requests' pool: the background has pools of its own and
	// never takes these connections.
	pool *pgxpool.Pool
	keys *idem.Keys
	line *betting.Line

	// placed counts PlaceBet's answers by result, the refusal's code or
	// "accepted"; a repeat under a key is not counted again.
	placed *prometheus.CounterVec
	ledger *LedgerMetrics

	// afterWrite, when set, is called after every step of PlaceBet that
	// writes, with the step's name: a test cuts the transaction there to see
	// that nothing of it stays. Nil in the service.
	afterWrite func(ctx context.Context, step string) error
}

// NewWallet returns the operations on the requests' pool, with the bets
// checked against the copy of the line and the ledger's operations counted
// by metrics.
func NewWallet(cfg Config, pool *pgxpool.Pool, line *betting.Line, metrics *LedgerMetrics) (*Wallet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	keys, err := idem.New(cfg.Keys)
	if err != nil {
		return nil, err
	}
	return &Wallet{
		cfg:  cfg,
		pool: pool,
		keys: keys,
		line: line,
		placed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bets_total",
			Help: "Bets placed, by result: accepted, or the code of the refusal. A repeat of a request is not counted again.",
		}, []string{"result"}),
		ledger: metrics,
	}, nil
}

// Collectors returns the metrics of the operations, for Telemetry.Register.
func (w *Wallet) Collectors() []prometheus.Collector {
	return []prometheus.Collector{w.placed}
}

// Config returns the configuration the operations run by, which the
// transport reads requests against.
func (w *Wallet) Config() Config {
	return w.cfg
}

// ErrNotReady means that the copy of the line is not read up to date yet:
// until it is, a bet would be checked against a part of the line, and its
// refusal stored under the client's key for good.
var ErrNotReady = errors.New("the service is still reading the line")

// Ready returns ErrNotReady until the copy of the line has caught up with
// its topic.
func (w *Wallet) Ready() error {
	select {
	case <-w.line.Ready():
		return nil
	default:
		return ErrNotReady
	}
}

func (w *Wallet) step(ctx context.Context, name string) error {
	if w.afterWrite == nil {
		return nil
	}
	return w.afterWrite(ctx, name)
}
