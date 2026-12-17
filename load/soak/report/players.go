package report

import (
	"fmt"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/measure/canary"
)

// playersSection writes what the players of the run came to: their calls
// through BFF, the repeats those needed and the process behind them. The
// repeats of k6's users are in the outcome of the load, beside the harness's.
func playersSection(b *strings.Builder, o *measure.Outcome) {
	pl := o.Player
	if pl == nil {
		return
	}
	b.WriteString("\n## Players\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Players registered, erased | %d, %d |\n", pl.Registered, pl.Erased)
	fmt.Fprintf(b, "| Repeats after a 503: POST /signup, DELETE /me, POST /signin, POST /token/refresh | %d, %d, %d, %d |\n",
		pl.SignUpRetries, pl.EraseRetries, pl.SigninRetries, pl.RefreshRetries)
	fmt.Fprintf(b, "| k6 users' repeats after a 503: POST /signin, POST /token/refresh | %d, %d |\n", o.SigninRetries, o.RefreshRetries)
	fmt.Fprintf(b, "| Limits set, of them changed; profiles read | %d, %d; %d |\n", pl.LimitsSet, pl.LimitChanges, pl.Reads)
	fmt.Fprintf(b, "| /me latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(pl.LatencyMs.P50), measure.Format(pl.LatencyMs.P95), measure.Format(pl.LatencyMs.P99), measure.Format(pl.LatencyMs.Worst))
	fmt.Fprintf(b, "| Sign-ins by an email through BFF; their latency p50 / p95 / p99 / worst, ms | %d; %s / %s / %s / %s |\n",
		pl.SignIns, measure.Format(pl.SigninLatencyMs.P50), measure.Format(pl.SigninLatencyMs.P95),
		measure.Format(pl.SigninLatencyMs.P99), measure.Format(pl.SigninLatencyMs.Worst))
	fmt.Fprintf(b, "| Versions of the players caused, lost in player.events | %d, %d |\n", pl.EventsExpected, pl.EventsLost)
	fmt.Fprintf(b, "| Players the projection of wallet-service holds otherwise | %d |\n", pl.ProjectionMismatches)
	if pl.FirstProblem != "" {
		fmt.Fprintf(b, "| First problem of the players | %s |\n", pl.FirstProblem)
	}
	memoryRows(b, "player-service", "Heap in use of player-service", pl.MemoryOutcome)
	fmt.Fprintf(b, "| Goroutines of player-service | slope %s per minute, peak %s |\n",
		measure.Format(pl.GoroutinesSlopePerMin), measure.Format(pl.GoroutinesPeak))
	fmt.Fprintf(b, "| Oldest event waiting in its outbox, worst sample | %s s |\n", measure.Format(pl.OutboxAgeWorstS))
	fmt.Fprintf(b, "| Pool %s in use, highest share; acquires waited in all | %s%%; %s s |\n",
		measure.PlayerPool, measure.Format(pl.PoolPeakShare*100), measure.Format(pl.PoolAcquireWaitS))
	fmt.Fprintf(b, "| Watchdog stalls of player-service | %s |\n", measure.Format(pl.WatchdogStalls))
	playersScenario(b)
}

// playersScenario tells what every player of the run does and what the end
// demands of its data.
func playersScenario(b *strings.Builder) {
	b.WriteString("\nEvery player of the run signs up through BFF with a name, an email and a\n")
	b.WriteString("document that carry the marker of the run, and gets a login in Keycloak that\n")
	b.WriteString("holds none of them; it signs in through BFF by its email and renews its\n")
	b.WriteString("tokens through BFF. At the rate of the players one sets a daily limit,\n")
	b.WriteString("sometimes the one it has, another reads its profile, which must be the one\n")
	b.WriteString("it registered, and a third signs in. Halfway through, five players of their own bet and erase\n")
	b.WriteString("themselves: then a bet of theirs is refused PLAYER_BLOCKED, their profile and\n")
	b.WriteString("their login are gone and a sign-in by their email is refused. Every version\n")
	b.WriteString("the calls caused must reach player.events, and the projection of\n")
	b.WriteString("wallet-service must hold every player at its version, erased or not, with\n")
	b.WriteString("its limit. A sign-up, an erasure, a sign-in or a renewal BFF answers 503 is\n")
	b.WriteString("repeated, as a client repeats it; a repeat that succeeds is no error, and the\n")
	b.WriteString("repeats have budgets of their own. Each k6 virtual user first renews its\n")
	b.WriteString("token copy at a point of the token's life it draws itself.\n")
}

// canarySection writes what the canary found of the run's personal-data
// marker, and where it looked.
func canarySection(b *strings.Builder, c *canary.Outcome) {
	if c == nil {
		return
	}
	b.WriteString("\n## Canary\n\n")
	fmt.Fprintf(b, "The marker of the run, in %d forms, found %d times; the Collector wrote %s MiB of spans during the run, "+
		"%d frames of them with spans of player-service.\n\n",
		c.Forms, c.Hits, measure.Format(float64(c.SpanBytesWritten)/measure.MiB), c.PlayerSpanFrames)
	tableHead(b, "Source", "Bytes", "Items")
	for _, source := range c.Sources {
		fmt.Fprintf(b, "| %s | %d | %d |\n", source.Name, source.Bytes, source.Items)
	}
	if len(c.Shown) > 0 {
		b.WriteString("\n")
		tableHead(b, "Hit: source", "Form")
		for _, hit := range c.Shown {
			fmt.Fprintf(b, "| %s | %s |\n", hit.Source, hit.Form)
		}
	}
	b.WriteString("\nOnce the services have stopped, the canary searches the logs of the services,\n")
	b.WriteString("every span the Collector wrote during the run, every message of every topic\n")
	b.WriteString("of Kafka and every row of every table of every schema for the marker of the\n")
	b.WriteString("personal data of the run: as it is, in hex and in base64 at each of its three\n")
	b.WriteString("places in a group of three bytes. An item is a line, a frame of spans, a\n")
	b.WriteString("message or a row. A source with nothing in it fails the run.\n")
}
