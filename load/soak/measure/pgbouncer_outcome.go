package measure

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// PoolOutcome is what the samples saw of one pool.
type PoolOutcome struct {
	PoolKey
	// WaitWorstMs is the longest wait of a client of the pool in a sample.
	WaitWorstMs float64 `json:"wait_worst_ms"`
	// WaitingPeak is the most clients of the pool waiting in a sample.
	WaitingPeak int64 `json:"waiting_peak"`
	// Transactions, WaitTotalMs and WaitPerTransactionMs are from the first
	// sample of the pool to its last: the transactions of the alias, how
	// long its clients waited for a server connection in all, and that per
	// transaction, which the budget pgbouncer_wait_per_xact_ms judges.
	Transactions         int64   `json:"transactions"`
	WaitTotalMs          float64 `json:"wait_total_ms"`
	WaitPerTransactionMs float64 `json:"wait_per_transaction_ms"`
}

// errPgBouncerRestarted is the failure of a run in which PgBouncer started
// again: its totals began from zero, and a wait over the run cannot be told
// any more.
var errPgBouncerRestarted = errors.New("PgBouncer restarted during the run")

// PgBouncer turns the samples into the worst of every pool, in the
// order the pools were first seen. The totals of SHOW STATS are taken as
// the differences between one sample and the next: a total that went back
// means PgBouncer started again, and the run fails with that reason instead
// of reading the new PgBouncer's totals as the run's waits.
func PgBouncer(samples []PgBouncerSample) ([]PoolOutcome, error) {
	if len(samples) == 0 {
		return nil, errors.New("no sample of the pools of PgBouncer was taken")
	}
	var pools []PoolOutcome
	// last has the totals of every pool in the last sample it was in, and
	// lastAt the time of that sample.
	var last []PoolWait
	var lastAt []time.Duration
	var waited []time.Duration
	for _, s := range samples {
		for _, pool := range s.Pools {
			i := slices.IndexFunc(pools, func(seen PoolOutcome) bool { return seen.PoolKey == pool.PoolKey })
			if i < 0 {
				pools = append(pools, PoolOutcome{PoolKey: pool.PoolKey})
				last, lastAt, waited = append(last, pool), append(lastAt, s.At), append(waited, 0)
				i = len(pools) - 1
			}
			if pool.Waited < last[i].Waited || pool.Transactions < last[i].Transactions {
				return nil, fmt.Errorf("%w: the totals of the pool %s went back between the samples at %s and %s",
					errPgBouncerRestarted, pool.PoolKey, lastAt[i].Round(time.Second), s.At.Round(time.Second))
			}
			pools[i].WaitWorstMs = max(pools[i].WaitWorstMs, float64(pool.MaxWait)/float64(time.Millisecond))
			pools[i].WaitingPeak = max(pools[i].WaitingPeak, pool.Waiting)
			pools[i].Transactions += pool.Transactions - last[i].Transactions
			waited[i] += pool.Waited - last[i].Waited
			last[i], lastAt[i] = pool, s.At
		}
	}
	for i := range pools {
		pools[i].WaitTotalMs = float64(waited[i]) / float64(time.Millisecond)
		if pools[i].Transactions > 0 {
			pools[i].WaitPerTransactionMs = pools[i].WaitTotalMs / float64(pools[i].Transactions)
		}
	}
	return pools, nil
}

// PoolNames lists pools for a line of the report.
func PoolNames(pools []PoolKey) string {
	names := make([]string, len(pools))
	for i, pool := range pools {
		names[i] = pool.String()
	}
	return strings.Join(names, ", ")
}
