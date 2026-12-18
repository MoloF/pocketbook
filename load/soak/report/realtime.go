package report

import (
	"fmt"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// realtimeSection writes what realtime-service came to: its connections, its
// goroutines, the deltas and events it sent, and its stop under clients.
func realtimeSection(b *strings.Builder, r *measure.RealtimeOutcome) {
	if r == nil {
		return
	}
	b.WriteString("\n## Realtime\n\n")
	tableHead(b, "What", "Value")
	memoryRows(b, "realtime-service", "Heap in use of realtime-service", r.MemoryOutcome)
	fmt.Fprintf(b, "| Goroutines slope / peak | %s per min / %s |\n", measure.Format(r.GoroutinesSlopePerMin), measure.Format(r.GoroutinesPeak))
	fmt.Fprintf(b, "| Goroutines less two for every connection, floor at the start and the end of the last two thirds | %s, %s |\n",
		measure.Format(r.GoroutinesFloorStart), measure.Format(r.GoroutinesFloorEnd))
	fmt.Fprintf(b, "| Goroutines before the clients, once they had gone, excess | %s, %s, %s |\n",
		measure.Format(r.GoroutinesBaseline), measure.Format(r.GoroutinesEnd), measure.Format(r.GoroutinesEndExcess))
	fmt.Fprintf(b, "| Connections, highest in a sample and once the clients had gone | %s, %s |\n",
		measure.Format(r.ConnectionsPeak), measure.Format(r.ConnectionsEnd))
	fmt.Fprintf(b, "| Selections the deltas carried; of no state the harness read; of a state written before the load, not timed | %d; %d; %d |\n",
		r.Deltas, r.DeltasUnmatched, r.DeltasBeforeLoad)
	fmt.Fprintf(b, "| Delta latency from the load's start p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(r.DeltaLatencyMs.P50), measure.Format(r.DeltaLatencyMs.P95),
		measure.Format(r.DeltaLatencyMs.P99), measure.Format(r.DeltaLatencyMs.Worst))
	fmt.Fprintf(b, "| Events of accepted bets: came, expected, missed, excused | %d, %d, %d, %d |\n",
		r.BetEvents, r.EventsExpected, r.EventsMissed, r.EventsExcused)
	fmt.Fprintf(b, "| Event latency p50 / p95 / p99 / worst, ms | %s / %s / %s / %s |\n",
		measure.Format(r.EventLatencyMs.P50), measure.Format(r.EventLatencyMs.P95),
		measure.Format(r.EventLatencyMs.P99), measure.Format(r.EventLatencyMs.Worst))
	fmt.Fprintf(b, "| Seq and protocol violations | %d |\n", r.SeqViolations)
	if r.FirstSeqViolation != "" {
		fmt.Fprintf(b, "| First violation | %s |\n", r.FirstSeqViolation)
	}
	fmt.Fprintf(b, "| Unexpected closes | %d |\n", r.UnexpectedCloses)
	if r.FirstUnexpectedClose != "" {
		fmt.Fprintf(b, "| First unexpected close | %s |\n", r.FirstUnexpectedClose)
	}
	fmt.Fprintf(b, "| Personal events the guests got | %d |\n", r.GuestPersonalEvents)
	fmt.Fprintf(b, "| Probes closed: slow client 1013, unknown command 1008 | %d, %d |\n", r.SlowClientsClosed, r.UnknownCommandsClosed)
	fmt.Fprintf(b, "| Messages of Kafka skipped | %s |\n", measure.Format(r.MessagesSkipped))
	fmt.Fprintf(b, "| Lag of the copy of the line, highest in a sample | %s s |\n", measure.Format(r.ProjectionLagWorstS))
	fmt.Fprintf(b, "| Watchdog stalls | %s |\n", measure.Format(r.WatchdogStalls))
	fmt.Fprintf(b, "| Stop with %d clients connected, SIGTERM to exit | %s s |\n", profile.ShutdownClients, measure.Format(r.ShutdownS))
	realtimeScenario(b)
}

// realtimeScenario tells what the clients of the run did and how the service
// is judged on them.
func realtimeScenario(b *strings.Builder) {
	b.WriteString("\nEvery player of the run keeps a connection with a ticket of BFF: live, five\n")
	b.WriteString("events and five markets; it swaps a topic every 20 s and connects again every\n")
	b.WriteString("minute, closing the old connection once the new one is subscribed. A delta\n")
	b.WriteString("runs from the timestamp of its LineUpdated in line.odds to the client, for the\n")
	b.WriteString("states written from the load's start on; an event of a bet runs from the answer\n")
	b.WriteString("to POST /bets to a connection of its player, which has to get it unless it had\n")
	b.WriteString("no connection then. A probe that stops reading must be\n")
	b.WriteString("closed with 1013, one that sends an unknown command with 1008. At the end the\n")
	b.WriteString("clients go, and the service must come back to no connection and to the\n")
	b.WriteString("goroutines it had before them; then twenty clients connect and the service is\n")
	b.WriteString("stopped under them, and each must get 1001.\n")
}
