package report

import (
	"fmt"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// pgBouncerSection writes a row for every pool of PgBouncer: what its
// clients waited for a server connection, in a sample and over the run.
func pgBouncerSection(b *strings.Builder, pools []measure.PoolOutcome) {
	if len(pools) == 0 {
		return
	}
	b.WriteString("\n## PgBouncer\n\n")
	tableHead(b, "Pool: alias/user", "Longest wait for a server connection, worst sample, ms",
		"Clients waiting, highest in a sample", "Transactions", "Waited in all, ms", "Waited per transaction, ms")
	for _, pool := range pools {
		fmt.Fprintf(b, "| %s | %s | %d | %d | %s | %s |\n", pool.String(), measure.Format(pool.WaitWorstMs), pool.WaitingPeak,
			pool.Transactions, measure.Format(pool.WaitTotalMs), measure.Format(pool.WaitPerTransactionMs))
	}
	b.WriteString("\nEvery sample reads SHOW POOLS from the console of PgBouncer: maxwait is how\n")
	b.WriteString("long the oldest client still waiting for a server connection has waited.\n")
	b.WriteString("A wait that ended between two samples is not in it, so the last three columns\n")
	b.WriteString("add up the waits of SHOW STATS between the samples, from the first to the\n")
	b.WriteString("last. Two budgets judge every pool: the worst sample, and the wait per\n")
	b.WriteString("transaction. A total that goes back fails the run: PgBouncer restarted.\n")
}
