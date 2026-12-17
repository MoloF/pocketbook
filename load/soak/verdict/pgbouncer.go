package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// pgBouncer adds the two waits of every pool in PgBouncer; as with the pools
// of the service, one budget judges each pool on its own.
func (l *checklist) pgBouncer(b profile.Budgets, pools []measure.PoolOutcome) {
	for _, pool := range pools {
		l.atMost("PgBouncer wait worst "+pool.String(), "ms", pool.WaitWorstMs, b.PgBouncerWaitWorstMs)
		l.atMost("PgBouncer wait per transaction "+pool.String(), "ms", pool.WaitPerTransactionMs, b.PgBouncerWaitPerXactMs)
	}
}
